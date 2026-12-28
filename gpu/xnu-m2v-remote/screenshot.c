// SPDX-License-Identifier: GPL-2.0-or-later
#include <setjmp.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <jpeglib.h>
#include <png.h>
#include "screenshot.h"
#include "mux.h"
#include "xnu_m2v_server.h"

struct safe_jpeg_err {
    struct jpeg_error_mgr pub;
    jmp_buf jb;
};

static void safe_jpeg_error_exit(j_common_ptr cinfo) {
    struct safe_jpeg_err *err = (struct safe_jpeg_err *)cinfo->err;
    longjmp(err->jb, 1);
}

static bool encode_jpeg_bgra(const uint8_t *bgra, uint32_t w, uint32_t h, uint32_t quality,
                             uint8_t **out_buf, size_t *out_len) {
    struct jpeg_compress_struct cinfo;
    struct safe_jpeg_err jerr;
    unsigned char * volatile mem = NULL;
    unsigned long mem_size = 0;
    uint8_t * volatile row = NULL;

    cinfo.err = jpeg_std_error(&jerr.pub);
    jerr.pub.error_exit = safe_jpeg_error_exit;
    if (setjmp(jerr.jb)) {
        free(row);
        free(mem);
        jpeg_destroy_compress(&cinfo);
        return false;
    }

    jpeg_create_compress(&cinfo);
    jpeg_mem_dest(&cinfo, (unsigned char **)&mem, &mem_size);

    cinfo.image_width = w;
    cinfo.image_height = h;
    cinfo.input_components = 3;
    cinfo.in_color_space = JCS_RGB;
    jpeg_set_defaults(&cinfo);
    if (quality < 1 || quality > 100) quality = 85;
    jpeg_set_quality(&cinfo, (int)quality, TRUE);
    jpeg_start_compress(&cinfo, TRUE);

    row = malloc((size_t)w * 3);
    if (!row) {
        jpeg_destroy_compress(&cinfo);
        free(mem);
        return false;
    }
    for (uint32_t y = 0; y < h; y++) {
        const uint8_t *s = bgra + (size_t)y * w * 4;
        uint8_t *r = row;
        for (uint32_t x = 0; x < w; x++) {
            r[x * 3 + 0] = s[x * 4 + 2]; /* R */
            r[x * 3 + 1] = s[x * 4 + 1]; /* G */
            r[x * 3 + 2] = s[x * 4 + 0]; /* B */
        }
        JSAMPROW rp[1] = { r };
        jpeg_write_scanlines(&cinfo, rp, 1);
    }
    free(row);
    row = NULL;
    jpeg_finish_compress(&cinfo);
    jpeg_destroy_compress(&cinfo);

    *out_buf = mem;
    *out_len = (size_t)mem_size;
    return true;
}

struct png_mem {
    uint8_t *data;
    size_t len;
    size_t cap;
    bool err;
};

static void png_write_cb(png_structp p, png_bytep data, png_size_t length) {
    struct png_mem *m = (struct png_mem *)png_get_io_ptr(p);
    if (m->err) return;
    if (m->len + length > m->cap) {
        size_t ncap = m->cap ? m->cap * 2 : 65536;
        while (ncap < m->len + length) ncap *= 2;
        uint8_t *nd = realloc(m->data, ncap);
        if (!nd) { m->err = true; return; }
        m->data = nd;
        m->cap = ncap;
    }
    memcpy(m->data + m->len, data, length);
    m->len += length;
}

static bool encode_png_bgra(const uint8_t *bgra, uint32_t w, uint32_t h,
                            uint8_t **out_buf, size_t *out_len) {
    png_structp png = png_create_write_struct(PNG_LIBPNG_VER_STRING, NULL, NULL, NULL);
    if (!png) return false;
    png_infop info = png_create_info_struct(png);
    if (!info) { png_destroy_write_struct(&png, NULL); return false; }

    struct png_mem mem = { 0 };
    uint8_t *row = malloc((size_t)w * 4);
    if (!row) { png_destroy_write_struct(&png, &info); return false; }

    if (setjmp(png_jmpbuf(png))) {
        free(row);
        free(mem.data);
        png_destroy_write_struct(&png, &info);
        return false;
    }
    png_set_write_fn(png, &mem, png_write_cb, NULL);
    png_set_IHDR(png, info, w, h, 8, PNG_COLOR_TYPE_RGBA,
                 PNG_INTERLACE_NONE, PNG_COMPRESSION_TYPE_DEFAULT, PNG_FILTER_TYPE_DEFAULT);
    png_set_compression_level(png, 3);
    png_write_info(png, info);

    for (uint32_t y = 0; y < h; y++) {
        const uint8_t *s = bgra + (size_t)y * w * 4;
        for (uint32_t x = 0; x < w; x++) {
            row[x * 4 + 0] = s[x * 4 + 2]; /* R */
            row[x * 4 + 1] = s[x * 4 + 1]; /* G */
            row[x * 4 + 2] = s[x * 4 + 0]; /* B */
            row[x * 4 + 3] = s[x * 4 + 3]; /* A */
        }
        png_write_row(png, row);
    }
    png_write_end(png, NULL);
    free(row);
    png_destroy_write_struct(&png, &info);
    if (mem.err || !mem.data) { free(mem.data); return false; }
    *out_buf = mem.data;
    *out_len = mem.len;
    return true;
}

static uint8_t *downscale_bgra_nn(const uint8_t *src, uint32_t sw, uint32_t sh, uint32_t dw, uint32_t dh) {
    uint8_t *dst = malloc((size_t)dw * dh * 4);
    if (!dst) return NULL;
    for (uint32_t y = 0; y < dh; y++) {
        uint32_t sy = (uint32_t)((uint64_t)y * sh / dh);
        const uint8_t *srow = src + (size_t)sy * sw * 4;
        uint8_t *drow = dst + (size_t)y * dw * 4;
        for (uint32_t x = 0; x < dw; x++) {
            uint32_t sx = (uint32_t)((uint64_t)x * sw / dw);
            memcpy(drow + (size_t)x * 4, srow + (size_t)sx * 4, 4);
        }
    }
    return dst;
}

bool xm2v_screenshot_encode(Xm2vDevice *dev, const Xm2vTexture *tex,
                            uint32_t format, uint32_t quality, uint32_t max_w, uint32_t max_h,
                            uint8_t **out_buf, size_t *out_len,
                            uint32_t *out_w, uint32_t *out_h) {
    if (!dev || !tex || !out_buf || !out_len) return false;
    uint32_t w = 0, h = 0; uint64_t fmt = 0;
    if (!xm2v_texture_dims(tex, &w, &h, &fmt) || !w || !h || w > 8192 || h > 8192) return false;

    size_t raw_sz = (size_t)w * h * 4;
    uint8_t *bgra = malloc(raw_sz);
    if (!bgra) return false;

    uint32_t sw = 0, sh = 0;
    if (!xm2v_texture_snapshot_bgra(dev, tex, bgra, &sw, &sh, raw_sz)) {
        free(bgra);
        return false;
    }

    const uint8_t *enc_src = bgra;
    uint8_t *scaled = NULL;
    uint32_t ew = sw, eh = sh;
    if ((max_w && sw > max_w) || (max_h && sh > max_h)) {
        double sx = max_w ? (double)max_w / sw : 1.0;
        double sy = max_h ? (double)max_h / sh : 1.0;
        double scale = sx < sy ? sx : sy;
        if (scale < 1.0) {
            ew = (uint32_t)(sw * scale); if (!ew) ew = 1;
            eh = (uint32_t)(sh * scale); if (!eh) eh = 1;
            scaled = downscale_bgra_nn(bgra, sw, sh, ew, eh);
            if (scaled) enc_src = scaled; else { ew = sw; eh = sh; }
        }
    }

    bool ok = (format == XM2V_IMG_PNG)
        ? encode_png_bgra(enc_src, ew, eh, out_buf, out_len)
        : encode_jpeg_bgra(enc_src, ew, eh, quality, out_buf, out_len);
    free(scaled);
    free(bgra);
    if (ok) {
        if (out_w) *out_w = ew;
        if (out_h) *out_h = eh;
    }
    return ok;
}
