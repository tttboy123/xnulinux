// SPDX-License-Identifier: GPL-2.0-or-later
//! Linux-only Vulkan export ring (VK_KHR_external_memory_fd + VK_KHR_external_semaphore_fd)
//! and on-demand BGRA8 snapshot helpers for remote NVENC zero-copy & /screenshot.

use ash::vk;
use metal2vulkan::metal::PixelFormat;
use metal2vulkan_runtime::{CommandQueue, Device, Origin, Region, Size, Texture};
use std::ffi::c_void;
use std::sync::Mutex;

#[repr(C)]
pub struct Xm2vExportSlotInfo {
    pub mem_fd: i32,
    pub sem_ready_fd: i32,
    pub sem_done_fd: i32,
    pub external_ok: u32,
    pub mem_size: u64,
    pub mem_offset: u64,
    pub width: u32,
    pub height: u32,
    pub vk_format: u32,
    pub row_pitch: u32,
}

#[repr(C)]
pub struct Xm2vShaderCacheStats {
    pub hits: u64,
    pub misses: u64,
    pub function_hits: u64,
    pub function_misses: u64,
    pub render_pipeline_hits: u64,
    pub render_pipeline_misses: u64,
    pub writes: u64,
    pub evictions: u64,
    pub driver_loads: u64,
}

struct ExportSlot {
    image: vk::Image,
    memory: vk::DeviceMemory,
    mem_size: u64,
    mem_fd: i32,
    sem_ready: vk::Semaphore,
    sem_done: vk::Semaphore,
    sem_ready_fd: i32,
    sem_done_fd: i32,
    external_ok: bool,
    fence: vk::Fence,
    cmd: vk::CommandBuffer,
    initialized: bool,
    in_flight: bool,
    await_done_sem: bool,
}

pub struct Xm2vExportRing {
    dev: Device,
    queue: CommandQueue,
    width: u32,
    height: u32,
    cmd_pool: vk::CommandPool,
    staging_buf: vk::Buffer,
    staging_mem: vk::DeviceMemory,
    staging_ptr: *mut u8,
    staging_size: u64,
    slots: Mutex<Vec<ExportSlot>>,
}

unsafe impl Send for Xm2vExportRing {}
unsafe impl Sync for Xm2vExportRing {}

fn find_memory_type(
    mem_props: &vk::PhysicalDeviceMemoryProperties,
    type_bits: u32,
    required: vk::MemoryPropertyFlags,
) -> Option<u32> {
    for i in 0..mem_props.memory_type_count {
        if (type_bits & (1u32 << i)) != 0
            && mem_props.memory_types[i as usize]
                .property_flags
                .contains(required)
        {
            return Some(i);
        }
    }
    None
}

fn dup_fd_or_neg1(fd: i32) -> i32 {
    if fd < 0 {
        return -1;
    }
    unsafe { libc::fcntl(fd, libc::F_DUPFD_CLOEXEC, 0) }
}

impl Xm2vExportRing {
    pub fn new(dev: &Device, width: u32, height: u32, slot_count: u32) -> Result<Self, String> {
        if width == 0 || height == 0 || width > 8192 || height > 8192 {
            return Err(format!("invalid export ring dimensions {width}x{height}"));
        }
        let nslots = slot_count.clamp(1, 4) as usize;
        let queue = dev
            .new_command_queue()
            .map_err(|e| format!("export_ring new_command_queue: {e:?}"))?;

        let has_ext_mem = dev.enables_extension(ash::khr::external_memory_fd::NAME);
        let has_ext_sem = dev.enables_extension(ash::khr::external_semaphore_fd::NAME);

        let raw = unsafe { dev.raw() };
        let vk_dev = raw.device;
        let mem_props =
            unsafe { raw.instance.get_physical_device_memory_properties(raw.physical_device) };

        let ext_mem_loader = if has_ext_mem {
            Some(ash::khr::external_memory_fd::Device::new(raw.instance, vk_dev))
        } else {
            None
        };
        let ext_sem_loader = if has_ext_sem {
            Some(ash::khr::external_semaphore_fd::Device::new(raw.instance, vk_dev))
        } else {
            None
        };

        let pool_info = vk::CommandPoolCreateInfo::default()
            .flags(vk::CommandPoolCreateFlags::RESET_COMMAND_BUFFER)
            .queue_family_index(raw.queue_family);
        let cmd_pool = unsafe { vk_dev.create_command_pool(&pool_info, None) }
            .map_err(|e| format!("create_command_pool: {e:?}"))?;

        let alloc_cmd = vk::CommandBufferAllocateInfo::default()
            .command_pool(cmd_pool)
            .level(vk::CommandBufferLevel::PRIMARY)
            .command_buffer_count(nslots as u32);
        let cmds = unsafe { vk_dev.allocate_command_buffers(&alloc_cmd) }.map_err(|e| {
            unsafe { vk_dev.destroy_command_pool(cmd_pool, None) };
            format!("allocate_command_buffers: {e:?}")
        })?;

        // Host-visible staging buffer for snapshot/mock verification
        let staging_size = (width as u64) * (height as u64) * 4;
        let buf_info = vk::BufferCreateInfo::default()
            .size(staging_size)
            .usage(vk::BufferUsageFlags::TRANSFER_SRC | vk::BufferUsageFlags::TRANSFER_DST)
            .sharing_mode(vk::SharingMode::EXCLUSIVE);
        let staging_buf = unsafe { vk_dev.create_buffer(&buf_info, None) }.map_err(|e| {
            unsafe { vk_dev.destroy_command_pool(cmd_pool, None) };
            format!("create_buffer staging: {e:?}")
        })?;
        let sreq = unsafe { vk_dev.get_buffer_memory_requirements(staging_buf) };
        let smem_type = find_memory_type(
            &mem_props,
            sreq.memory_type_bits,
            vk::MemoryPropertyFlags::HOST_VISIBLE | vk::MemoryPropertyFlags::HOST_COHERENT,
        )
        .ok_or_else(|| "no host-visible staging memory type".to_string())?;
        let salloc = vk::MemoryAllocateInfo::default()
            .allocation_size(sreq.size)
            .memory_type_index(smem_type);
        let staging_mem = unsafe { vk_dev.allocate_memory(&salloc, None) }.map_err(|e| {
            unsafe {
                vk_dev.destroy_buffer(staging_buf, None);
                vk_dev.destroy_command_pool(cmd_pool, None);
            }
            format!("allocate staging memory: {e:?}")
        })?;
        unsafe { vk_dev.bind_buffer_memory(staging_buf, staging_mem, 0) }.map_err(|e| {
            unsafe {
                vk_dev.free_memory(staging_mem, None);
                vk_dev.destroy_buffer(staging_buf, None);
                vk_dev.destroy_command_pool(cmd_pool, None);
            }
            format!("bind staging memory: {e:?}")
        })?;
        let staging_ptr = unsafe {
            vk_dev.map_memory(staging_mem, 0, staging_size, vk::MemoryMapFlags::empty())
        }
        .map_err(|e| {
            unsafe {
                vk_dev.free_memory(staging_mem, None);
                vk_dev.destroy_buffer(staging_buf, None);
                vk_dev.destroy_command_pool(cmd_pool, None);
            }
            format!("map staging memory: {e:?}")
        })? as *mut u8;

        let mut slots = Vec::with_capacity(nslots);
        for cmd in cmds {
            let slot = Self::create_slot(
                vk_dev,
                &mem_props,
                ext_mem_loader.as_ref(),
                ext_sem_loader.as_ref(),
                width,
                height,
                cmd,
            );
            match slot {
                Ok(s) => slots.push(s),
                Err(e) => {
                    for s in slots {
                        Self::destroy_slot(vk_dev, s);
                    }
                    unsafe {
                        vk_dev.unmap_memory(staging_mem);
                        vk_dev.free_memory(staging_mem, None);
                        vk_dev.destroy_buffer(staging_buf, None);
                        vk_dev.destroy_command_pool(cmd_pool, None);
                    }
                    return Err(e);
                }
            }
        }

        Ok(Self {
            dev: dev.clone(),
            queue,
            width,
            height,
            cmd_pool,
            staging_buf,
            staging_mem,
            staging_ptr,
            staging_size,
            slots: Mutex::new(slots),
        })
    }

    fn create_slot(
        vk_dev: &ash::Device,
        mem_props: &vk::PhysicalDeviceMemoryProperties,
        ext_mem: Option<&ash::khr::external_memory_fd::Device>,
        ext_sem: Option<&ash::khr::external_semaphore_fd::Device>,
        width: u32,
        height: u32,
        cmd: vk::CommandBuffer,
    ) -> Result<ExportSlot, String> {
        let want_ext = ext_mem.is_some() && ext_sem.is_some();

        // Try external opaque_fd allocation first, fall back to plain device-local VkImage if unsupported.
        let mut try_ext = want_ext;
        let (image, memory, mem_size, mem_fd) = loop {
            let mut ext_img_info = vk::ExternalMemoryImageCreateInfo::default()
                .handle_types(vk::ExternalMemoryHandleTypeFlags::OPAQUE_FD);
            let mut img_info = vk::ImageCreateInfo::default()
                .image_type(vk::ImageType::TYPE_2D)
                .format(vk::Format::B8G8R8A8_UNORM)
                .extent(vk::Extent3D { width, height, depth: 1 })
                .mip_levels(1)
                .array_layers(1)
                .samples(vk::SampleCountFlags::TYPE_1)
                .tiling(vk::ImageTiling::OPTIMAL)
                .usage(
                    vk::ImageUsageFlags::TRANSFER_DST
                        | vk::ImageUsageFlags::TRANSFER_SRC
                        | vk::ImageUsageFlags::SAMPLED,
                )
                .sharing_mode(vk::SharingMode::EXCLUSIVE)
                .initial_layout(vk::ImageLayout::UNDEFINED);
            if try_ext {
                img_info = img_info.push_next(&mut ext_img_info);
            }
            let image = match unsafe { vk_dev.create_image(&img_info, None) } {
                Ok(img) => img,
                Err(_) if try_ext => {
                    try_ext = false;
                    continue;
                }
                Err(e) => return Err(format!("create_image: {e:?}")),
            };
            let req = unsafe { vk_dev.get_image_memory_requirements(image) };
            let mem_type = find_memory_type(
                mem_props,
                req.memory_type_bits,
                vk::MemoryPropertyFlags::DEVICE_LOCAL,
            )
            .or_else(|| find_memory_type(mem_props, req.memory_type_bits, vk::MemoryPropertyFlags::empty()))
            .ok_or_else(|| {
                unsafe { vk_dev.destroy_image(image, None) };
                "no suitable memory type for export image".to_string()
            })?;

            let mut export_alloc = vk::ExportMemoryAllocateInfo::default()
                .handle_types(vk::ExternalMemoryHandleTypeFlags::OPAQUE_FD);
            let mut ded_alloc = vk::MemoryDedicatedAllocateInfo::default().image(image);
            let mut alloc_info = vk::MemoryAllocateInfo::default()
                .allocation_size(req.size)
                .memory_type_index(mem_type);
            if try_ext {
                alloc_info = alloc_info.push_next(&mut export_alloc).push_next(&mut ded_alloc);
            }
            let memory = match unsafe { vk_dev.allocate_memory(&alloc_info, None) } {
                Ok(m) => m,
                Err(_) if try_ext => {
                    unsafe { vk_dev.destroy_image(image, None) };
                    try_ext = false;
                    continue;
                }
                Err(e) => {
                    unsafe { vk_dev.destroy_image(image, None) };
                    return Err(format!("allocate_memory export image: {e:?}"));
                }
            };
            if let Err(e) = unsafe { vk_dev.bind_image_memory(image, memory, 0) } {
                unsafe {
                    vk_dev.free_memory(memory, None);
                    vk_dev.destroy_image(image, None);
                }
                return Err(format!("bind_image_memory: {e:?}"));
            }
            if try_ext {
                let fd_info = vk::MemoryGetFdInfoKHR::default()
                    .memory(memory)
                    .handle_type(vk::ExternalMemoryHandleTypeFlags::OPAQUE_FD);
                match unsafe { ext_mem.unwrap().get_memory_fd(&fd_info) } {
                    Ok(fd) => break (image, memory, req.size, fd),
                    Err(_) => {
                        unsafe {
                            vk_dev.free_memory(memory, None);
                            vk_dev.destroy_image(image, None);
                        }
                        try_ext = false;
                        continue;
                    }
                }
            } else {
                break (image, memory, req.size, -1);
            }
        };

        let mut external_ok = try_ext && mem_fd >= 0;
        let (sem_ready, sem_done, sem_ready_fd, sem_done_fd) = if external_ok {
            let mut exp_sem = vk::ExportSemaphoreCreateInfo::default()
                .handle_types(vk::ExternalSemaphoreHandleTypeFlags::OPAQUE_FD);
            let sem_info = vk::SemaphoreCreateInfo::default().push_next(&mut exp_sem);
            let sr = unsafe { vk_dev.create_semaphore(&sem_info, None) };
            let sd = unsafe { vk_dev.create_semaphore(&sem_info, None) };
            match (sr, sd) {
                (Ok(sr), Ok(sd)) => {
                    let f1 = unsafe {
                        ext_sem.unwrap().get_semaphore_fd(
                            &vk::SemaphoreGetFdInfoKHR::default()
                                .semaphore(sr)
                                .handle_type(vk::ExternalSemaphoreHandleTypeFlags::OPAQUE_FD),
                        )
                    };
                    let f2 = unsafe {
                        ext_sem.unwrap().get_semaphore_fd(
                            &vk::SemaphoreGetFdInfoKHR::default()
                                .semaphore(sd)
                                .handle_type(vk::ExternalSemaphoreHandleTypeFlags::OPAQUE_FD),
                        )
                    };
                    match (f1, f2) {
                        (Ok(fd1), Ok(fd2)) => (sr, sd, fd1, fd2),
                        (f1, f2) => {
                            if let Ok(fd) = f1 { unsafe { libc::close(fd) }; }
                            if let Ok(fd) = f2 { unsafe { libc::close(fd) }; }
                            unsafe {
                                vk_dev.destroy_semaphore(sr, None);
                                vk_dev.destroy_semaphore(sd, None);
                            }
                            external_ok = false;
                            (vk::Semaphore::null(), vk::Semaphore::null(), -1, -1)
                        }
                    }
                }
                (sr, sd) => {
                    if let Ok(s) = sr { unsafe { vk_dev.destroy_semaphore(s, None) }; }
                    if let Ok(s) = sd { unsafe { vk_dev.destroy_semaphore(s, None) }; }
                    external_ok = false;
                    (vk::Semaphore::null(), vk::Semaphore::null(), -1, -1)
                }
            }
        } else {
            (vk::Semaphore::null(), vk::Semaphore::null(), -1, -1)
        };

        let fence = unsafe { vk_dev.create_fence(&vk::FenceCreateInfo::default(), None) }.map_err(|e| {
            if sem_ready_fd >= 0 { unsafe { libc::close(sem_ready_fd) }; }
            if sem_done_fd >= 0 { unsafe { libc::close(sem_done_fd) }; }
            if mem_fd >= 0 { unsafe { libc::close(mem_fd) }; }
            unsafe {
                if sem_ready != vk::Semaphore::null() { vk_dev.destroy_semaphore(sem_ready, None); }
                if sem_done != vk::Semaphore::null() { vk_dev.destroy_semaphore(sem_done, None); }
                vk_dev.free_memory(memory, None);
                vk_dev.destroy_image(image, None);
            }
            format!("create_fence: {e:?}")
        })?;

        Ok(ExportSlot {
            image,
            memory,
            mem_size,
            mem_fd,
            sem_ready,
            sem_done,
            sem_ready_fd,
            sem_done_fd,
            external_ok,
            fence,
            cmd,
            initialized: false,
            in_flight: false,
            await_done_sem: false,
        })
    }

    /// Wait only on this slot's fence (never global device_wait_idle, which would stall/race sibling clients).
    fn destroy_slot(vk_dev: &ash::Device, s: ExportSlot) {
        unsafe {
            if s.in_flight {
                let _ = vk_dev.wait_for_fences(&[s.fence], true, 5_000_000_000);
            }
            if s.sem_ready_fd >= 0 { libc::close(s.sem_ready_fd); }
            if s.sem_done_fd >= 0 { libc::close(s.sem_done_fd); }
            if s.mem_fd >= 0 { libc::close(s.mem_fd); }
            vk_dev.destroy_fence(s.fence, None);
            if s.sem_ready != vk::Semaphore::null() { vk_dev.destroy_semaphore(s.sem_ready, None); }
            if s.sem_done != vk::Semaphore::null() { vk_dev.destroy_semaphore(s.sem_done, None); }
            vk_dev.destroy_image(s.image, None);
            vk_dev.free_memory(s.memory, None);
        }
    }

    pub fn slot_info(&self, idx: u32) -> Result<Xm2vExportSlotInfo, String> {
        let slots = self.slots.lock().map_err(|_| "poisoned".to_string())?;
        let s = slots.get(idx as usize).ok_or_else(|| "slot out of range".to_string())?;
        Ok(Xm2vExportSlotInfo {
            mem_fd: dup_fd_or_neg1(s.mem_fd),
            sem_ready_fd: dup_fd_or_neg1(s.sem_ready_fd),
            sem_done_fd: dup_fd_or_neg1(s.sem_done_fd),
            external_ok: u32::from(s.external_ok),
            mem_size: s.mem_size,
            mem_offset: 0,
            width: self.width,
            height: self.height,
            vk_format: vk::Format::B8G8R8A8_UNORM.as_raw() as u32,
            row_pitch: self.width * 4,
        })
    }

    pub fn blit(
        &self,
        idx: u32,
        src: &Texture,
        signal_external_sem: bool,
        wait_cpu_fence: bool,
    ) -> Result<(), String> {
        let mut slots = self.slots.lock().map_err(|_| "poisoned".to_string())?;
        let s = slots.get_mut(idx as usize).ok_or_else(|| "slot out of range".to_string())?;
        let src_w = src.width() as i32;
        let src_h = src.height() as i32;
        let dst_w = self.width as i32;
        let dst_h = self.height as i32;
        let src_vk = unsafe { src.vk_image() };

        // Fallback for shadowed host textures that have no direct VkImage: read via get_bytes into staging_buf
        let use_staging_upload = if src_vk.is_none() {
            if src_w != dst_w || src_h != dst_h {
                return Err("shadowed source texture dimensions differ from export ring".to_string());
            }
            let pf = src.pixel_format();
            let swap_rb = match pf {
                PixelFormat::BGRA8Unorm | PixelFormat::BGRA8UnormSRGB => false,
                PixelFormat::RGBA8Unorm | PixelFormat::RGBA8UnormSRGB => true,
                other => {
                    return Err(format!(
                        "shadowed source pixel format {other:?} unsupported for BGRA8 export ring"
                    ));
                }
            };
            let dst_slice = unsafe {
                std::slice::from_raw_parts_mut(self.staging_ptr, self.staging_size as usize)
            };
            src.get_bytes(
                dst_slice,
                (self.width as u64) * 4,
                0,
                Region::new_2d(0, 0, self.width as u64, self.height as u64),
                0,
                0,
            )
            .map_err(|e| format!("export_ring fallback get_bytes: {e:?}"))?;
            if swap_rb {
                for px in dst_slice.chunks_exact_mut(4) {
                    px.swap(0, 2);
                }
            }
            true
        } else {
            false
        };

        let dst_img = s.image;
        let cmd = s.cmd;
        let fence = s.fence;
        let was_in_flight = s.in_flight;
        let old_dst_layout = if s.initialized {
            vk::ImageLayout::GENERAL
        } else {
            vk::ImageLayout::UNDEFINED
        };
        let sig_sem = if signal_external_sem && s.external_ok {
            Some(s.sem_ready)
        } else {
            None
        };
        let wait_sem = if signal_external_sem && s.external_ok && s.await_done_sem {
            Some(s.sem_done)
        } else {
            None
        };
        let staging_buf = self.staging_buf;

        let res: Result<(), String> = unsafe {
            self.queue.with_vk_queue(|vk_dev, vk_queue, _qf| {
                if was_in_flight {
                    vk_dev
                        .wait_for_fences(&[fence], true, 5_000_000_000)
                        .map_err(|e| format!("wait_for_fences prev blit: {e:?}"))?;
                }
                vk_dev
                    .reset_fences(&[fence])
                    .map_err(|e| format!("reset_fences: {e:?}"))?;
                vk_dev
                    .reset_command_buffer(cmd, vk::CommandBufferResetFlags::empty())
                    .map_err(|e| format!("reset_command_buffer: {e:?}"))?;
                vk_dev
                    .begin_command_buffer(
                        cmd,
                        &vk::CommandBufferBeginInfo::default()
                            .flags(vk::CommandBufferUsageFlags::ONE_TIME_SUBMIT),
                    )
                    .map_err(|e| format!("begin_command_buffer: {e:?}"))?;

                let sub = vk::ImageSubresourceRange {
                    aspect_mask: vk::ImageAspectFlags::COLOR,
                    base_mip_level: 0,
                    level_count: 1,
                    base_array_layer: 0,
                    layer_count: 1,
                };

                let dst_to_transfer = vk::ImageMemoryBarrier::default()
                    .src_access_mask(vk::AccessFlags::MEMORY_READ | vk::AccessFlags::MEMORY_WRITE)
                    .dst_access_mask(vk::AccessFlags::TRANSFER_WRITE)
                    .old_layout(old_dst_layout)
                    .new_layout(vk::ImageLayout::TRANSFER_DST_OPTIMAL)
                    .src_queue_family_index(vk::QUEUE_FAMILY_IGNORED)
                    .dst_queue_family_index(vk::QUEUE_FAMILY_IGNORED)
                    .image(dst_img)
                    .subresource_range(sub);

                if use_staging_upload {
                    vk_dev.cmd_pipeline_barrier(
                        cmd,
                        vk::PipelineStageFlags::ALL_COMMANDS,
                        vk::PipelineStageFlags::TRANSFER,
                        vk::DependencyFlags::empty(),
                        &[],
                        &[],
                        &[dst_to_transfer],
                    );
                    let copy = vk::BufferImageCopy::default()
                        .buffer_offset(0)
                        .buffer_row_length(0)
                        .buffer_image_height(0)
                        .image_subresource(vk::ImageSubresourceLayers {
                            aspect_mask: vk::ImageAspectFlags::COLOR,
                            mip_level: 0,
                            base_array_layer: 0,
                            layer_count: 1,
                        })
                        .image_extent(vk::Extent3D {
                            width: self.width,
                            height: self.height,
                            depth: 1,
                        });
                    vk_dev.cmd_copy_buffer_to_image(
                        cmd,
                        staging_buf,
                        dst_img,
                        vk::ImageLayout::TRANSFER_DST_OPTIMAL,
                        &[copy],
                    );
                } else {
                    let src_img = src_vk.unwrap();
                    let src_to_transfer = vk::ImageMemoryBarrier::default()
                        .src_access_mask(vk::AccessFlags::MEMORY_WRITE | vk::AccessFlags::MEMORY_READ)
                        .dst_access_mask(vk::AccessFlags::TRANSFER_READ)
                        .old_layout(vk::ImageLayout::GENERAL)
                        .new_layout(vk::ImageLayout::TRANSFER_SRC_OPTIMAL)
                        .src_queue_family_index(vk::QUEUE_FAMILY_IGNORED)
                        .dst_queue_family_index(vk::QUEUE_FAMILY_IGNORED)
                        .image(src_img)
                        .subresource_range(sub);
                    vk_dev.cmd_pipeline_barrier(
                        cmd,
                        vk::PipelineStageFlags::ALL_COMMANDS,
                        vk::PipelineStageFlags::TRANSFER,
                        vk::DependencyFlags::empty(),
                        &[],
                        &[],
                        &[src_to_transfer, dst_to_transfer],
                    );

                    let blit_region = vk::ImageBlit::default()
                        .src_subresource(vk::ImageSubresourceLayers {
                            aspect_mask: vk::ImageAspectFlags::COLOR,
                            mip_level: 0,
                            base_array_layer: 0,
                            layer_count: 1,
                        })
                        .src_offsets([
                            vk::Offset3D { x: 0, y: 0, z: 0 },
                            vk::Offset3D { x: src_w, y: src_h, z: 1 },
                        ])
                        .dst_subresource(vk::ImageSubresourceLayers {
                            aspect_mask: vk::ImageAspectFlags::COLOR,
                            mip_level: 0,
                            base_array_layer: 0,
                            layer_count: 1,
                        })
                        .dst_offsets([
                            vk::Offset3D { x: 0, y: 0, z: 0 },
                            vk::Offset3D { x: dst_w, y: dst_h, z: 1 },
                        ]);
                    vk_dev.cmd_blit_image(
                        cmd,
                        src_img,
                        vk::ImageLayout::TRANSFER_SRC_OPTIMAL,
                        dst_img,
                        vk::ImageLayout::TRANSFER_DST_OPTIMAL,
                        &[blit_region],
                        vk::Filter::LINEAR,
                    );

                    let src_back = vk::ImageMemoryBarrier::default()
                        .src_access_mask(vk::AccessFlags::TRANSFER_READ)
                        .dst_access_mask(vk::AccessFlags::MEMORY_READ | vk::AccessFlags::MEMORY_WRITE)
                        .old_layout(vk::ImageLayout::TRANSFER_SRC_OPTIMAL)
                        .new_layout(vk::ImageLayout::GENERAL)
                        .src_queue_family_index(vk::QUEUE_FAMILY_IGNORED)
                        .dst_queue_family_index(vk::QUEUE_FAMILY_IGNORED)
                        .image(src_img)
                        .subresource_range(sub);
                    vk_dev.cmd_pipeline_barrier(
                        cmd,
                        vk::PipelineStageFlags::TRANSFER,
                        vk::PipelineStageFlags::ALL_COMMANDS,
                        vk::DependencyFlags::empty(),
                        &[],
                        &[],
                        &[src_back],
                    );
                }

                let dst_back = vk::ImageMemoryBarrier::default()
                    .src_access_mask(vk::AccessFlags::TRANSFER_WRITE)
                    .dst_access_mask(vk::AccessFlags::MEMORY_READ | vk::AccessFlags::MEMORY_WRITE)
                    .old_layout(vk::ImageLayout::TRANSFER_DST_OPTIMAL)
                    .new_layout(vk::ImageLayout::GENERAL)
                    .src_queue_family_index(vk::QUEUE_FAMILY_IGNORED)
                    .dst_queue_family_index(vk::QUEUE_FAMILY_IGNORED)
                    .image(dst_img)
                    .subresource_range(sub);
                vk_dev.cmd_pipeline_barrier(
                    cmd,
                    vk::PipelineStageFlags::TRANSFER,
                    vk::PipelineStageFlags::ALL_COMMANDS,
                    vk::DependencyFlags::empty(),
                    &[],
                    &[],
                    &[dst_back],
                );
                vk_dev
                    .end_command_buffer(cmd)
                    .map_err(|e| format!("end_command_buffer: {e:?}"))?;

                let cmds = [cmd];
                let mut wait_sems = [vk::Semaphore::null()];
                let wait_stages = [vk::PipelineStageFlags::TRANSFER];
                let mut sig_sems = [vk::Semaphore::null()];
                let mut submit = vk::SubmitInfo::default().command_buffers(&cmds);
                if let Some(wsem) = wait_sem {
                    wait_sems[0] = wsem;
                    submit = submit
                        .wait_semaphores(&wait_sems)
                        .wait_dst_stage_mask(&wait_stages);
                }
                if let Some(sem) = sig_sem {
                    sig_sems[0] = sem;
                    submit = submit.signal_semaphores(&sig_sems);
                }
                vk_dev
                    .queue_submit(vk_queue, &[submit], fence)
                    .map_err(|e| format!("queue_submit: {e:?}"))?;
                if wait_cpu_fence {
                    vk_dev
                        .wait_for_fences(&[fence], true, 5_000_000_000)
                        .map_err(|e| format!("wait_for_fences: {e:?}"))?;
                }
                Ok(())
            })
        };
        if res.is_ok() {
            s.initialized = true;
            s.in_flight = !wait_cpu_fence;
            if sig_sem.is_some() {
                s.await_done_sem = true;
            }
        }
        res
    }

    pub fn read_slot(&self, idx: u32, dst: &mut [u8]) -> Result<(), String> {
        let need = (self.width as usize) * (self.height as usize) * 4;
        if dst.len() < need {
            return Err("read_slot buffer too small".to_string());
        }
        let mut slots = self.slots.lock().map_err(|_| "poisoned".to_string())?;
        let s = slots.get_mut(idx as usize).ok_or_else(|| "slot out of range".to_string())?;
        if !s.initialized {
            return Err("export slot not yet initialized".to_string());
        }
        let img = s.image;
        let cmd = s.cmd;
        let fence = s.fence;
        let was_in_flight = s.in_flight;
        let staging_buf = self.staging_buf;
        let w = self.width;
        let h = self.height;

        let res = unsafe {
            self.queue.with_vk_queue(|vk_dev, vk_queue, _qf| {
                if was_in_flight {
                    vk_dev
                        .wait_for_fences(&[fence], true, 5_000_000_000)
                        .map_err(|e| format!("wait_for_fences prev: {e:?}"))?;
                }
                vk_dev
                    .reset_fences(&[fence])
                    .map_err(|e| format!("reset_fences read: {e:?}"))?;
                vk_dev
                    .reset_command_buffer(cmd, vk::CommandBufferResetFlags::empty())
                    .map_err(|e| format!("reset_command_buffer read: {e:?}"))?;
                vk_dev
                    .begin_command_buffer(
                        cmd,
                        &vk::CommandBufferBeginInfo::default()
                            .flags(vk::CommandBufferUsageFlags::ONE_TIME_SUBMIT),
                    )
                    .map_err(|e| format!("begin_command_buffer read: {e:?}"))?;

                let sub = vk::ImageSubresourceRange {
                    aspect_mask: vk::ImageAspectFlags::COLOR,
                    base_mip_level: 0,
                    level_count: 1,
                    base_array_layer: 0,
                    layer_count: 1,
                };
                let to_src = vk::ImageMemoryBarrier::default()
                    .src_access_mask(vk::AccessFlags::MEMORY_WRITE)
                    .dst_access_mask(vk::AccessFlags::TRANSFER_READ)
                    .old_layout(vk::ImageLayout::GENERAL)
                    .new_layout(vk::ImageLayout::TRANSFER_SRC_OPTIMAL)
                    .src_queue_family_index(vk::QUEUE_FAMILY_IGNORED)
                    .dst_queue_family_index(vk::QUEUE_FAMILY_IGNORED)
                    .image(img)
                    .subresource_range(sub);
                vk_dev.cmd_pipeline_barrier(
                    cmd,
                    vk::PipelineStageFlags::ALL_COMMANDS,
                    vk::PipelineStageFlags::TRANSFER,
                    vk::DependencyFlags::empty(),
                    &[],
                    &[],
                    &[to_src],
                );
                let copy = vk::BufferImageCopy::default()
                    .buffer_offset(0)
                    .image_subresource(vk::ImageSubresourceLayers {
                        aspect_mask: vk::ImageAspectFlags::COLOR,
                        mip_level: 0,
                        base_array_layer: 0,
                        layer_count: 1,
                    })
                    .image_extent(vk::Extent3D { width: w, height: h, depth: 1 });
                vk_dev.cmd_copy_image_to_buffer(
                    cmd,
                    img,
                    vk::ImageLayout::TRANSFER_SRC_OPTIMAL,
                    staging_buf,
                    &[copy],
                );
                let to_gen = vk::ImageMemoryBarrier::default()
                    .src_access_mask(vk::AccessFlags::TRANSFER_READ)
                    .dst_access_mask(vk::AccessFlags::MEMORY_READ | vk::AccessFlags::MEMORY_WRITE)
                    .old_layout(vk::ImageLayout::TRANSFER_SRC_OPTIMAL)
                    .new_layout(vk::ImageLayout::GENERAL)
                    .src_queue_family_index(vk::QUEUE_FAMILY_IGNORED)
                    .dst_queue_family_index(vk::QUEUE_FAMILY_IGNORED)
                    .image(img)
                    .subresource_range(sub);
                vk_dev.cmd_pipeline_barrier(
                    cmd,
                    vk::PipelineStageFlags::TRANSFER,
                    vk::PipelineStageFlags::ALL_COMMANDS,
                    vk::DependencyFlags::empty(),
                    &[],
                    &[],
                    &[to_gen],
                );
                vk_dev
                    .end_command_buffer(cmd)
                    .map_err(|e| format!("end_command_buffer read: {e:?}"))?;
                let cmds = [cmd];
                let submit = vk::SubmitInfo::default().command_buffers(&cmds);
                vk_dev
                    .queue_submit(vk_queue, &[submit], fence)
                    .map_err(|e| format!("queue_submit read: {e:?}"))?;
                vk_dev
                    .wait_for_fences(&[fence], true, 5_000_000_000)
                    .map_err(|e| format!("wait_for_fences read: {e:?}"))?;
                std::ptr::copy_nonoverlapping(self.staging_ptr, dst.as_mut_ptr(), need);
                Ok(())
            })
        };
        if res.is_ok() {
            s.in_flight = false;
        }
        res
    }
}

impl Drop for Xm2vExportRing {
    fn drop(&mut self) {
        let raw = unsafe { self.dev.raw() };
        let vk_dev = raw.device;
        if let Ok(mut slots) = self.slots.lock() {
            for s in slots.drain(..) {
                Self::destroy_slot(vk_dev, s);
            }
        }
        unsafe {
            vk_dev.unmap_memory(self.staging_mem);
            vk_dev.free_memory(self.staging_mem, None);
            vk_dev.destroy_buffer(self.staging_buf, None);
            vk_dev.destroy_command_pool(self.cmd_pool, None);
        }
    }
}

pub fn snapshot_texture_bgra(
    dev: &Device,
    src: &Texture,
    dst_bgra: *mut c_void,
    out_w: *mut u32,
    out_h: *mut u32,
    max_bytes: usize,
) -> Result<(), String> {
    let w = src.width() as u32;
    let h = src.height() as u32;
    if w == 0 || h == 0 {
        return Err("empty texture".to_string());
    }
    if !out_w.is_null() { unsafe { *out_w = w; } }
    if !out_h.is_null() { unsafe { *out_h = h; } }
    let need = (w as usize) * (h as usize) * 4;
    if dst_bgra.is_null() || max_bytes < need {
        return Err(format!("snapshot buffer too small (need {need}, got {max_bytes})"));
    }
    let dst = unsafe { std::slice::from_raw_parts_mut(dst_bgra.cast::<u8>(), need) };
    let pf = src.pixel_format();
    if matches!(pf, PixelFormat::BGRA8Unorm | PixelFormat::BGRA8UnormSRGB) {
        src.get_bytes(
            dst,
            (w as u64) * 4,
            0,
            Region {
                origin: Origin { x: 0, y: 0, z: 0 },
                size: Size { width: w as u64, height: h as u64, depth: 1 },
            },
            0,
            0,
        )
        .map_err(|e| format!("snapshot get_bytes: {e:?}"))?;
        return Ok(());
    }
    // Non-BGRA8 format (e.g. RGBA8, RGBA16Float, BGR10A2): normalize via GPU blit into BGRA8
    let ring = Xm2vExportRing::new(dev, w, h, 1)?;
    ring.blit(0, src, false, true)?;
    ring.read_slot(0, dst)
}
