use image::codecs::png::PngEncoder;
use image::{ColorType, ExtendedColorType, ImageEncoder};
use windows::Win32::{
    Foundation::{BOOL, HWND, LPARAM, RECT},
    Graphics::Gdi::*
    ,
    UI::WindowsAndMessaging::*,
    Storage::Xps::PrintWindow,
};

/// Finds the first top-level window for a given PID.

struct EnumData {
    target_pid: u32,
    result_hwnd: HWND,
}

pub(crate) fn find_window_by_pid(pid: u32) -> Option<HWND> {
    unsafe extern "system" fn enum_proc(hwnd: HWND, lparam: LPARAM) -> BOOL {
        let mut window_pid = 0;
        GetWindowThreadProcessId(hwnd, Some(&mut window_pid));

        let data = &mut *(lparam.0 as *mut EnumData);
        if window_pid == data.target_pid && IsWindowVisible(hwnd).as_bool() {
            data.result_hwnd = hwnd;
            return BOOL(0); // Stop enumeration
        }

        BOOL(1) // Continue
    }

    let mut data = EnumData {
        target_pid: pid,
        result_hwnd: HWND(0),
    };

    unsafe {
        EnumWindows(Some(enum_proc), LPARAM(&mut data as *mut _ as isize));
    }

    if data.result_hwnd.0 != 0 {
        Some(data.result_hwnd)
    } else {
        None
    }
}

fn bitmap_to_png_bytes(hbitmap: HBITMAP, width: i32, height: i32) -> Result<Vec<u8>, String> {
    unsafe {
        let mut bmp: BITMAP = std::mem::zeroed();
        GetObjectW(hbitmap, std::mem::size_of::<BITMAP>() as i32, *(&mut bmp as *mut _ as *mut _));

        // Row size must be DWORD (4-byte) aligned
        let row_stride = ((width * 3 + 3) & !3) as usize;
        let pixel_data_size = row_stride * height as usize;
        let mut pixel_data = vec![0u8; pixel_data_size];

        let mut bmi = BITMAPINFO {
            bmiHeader: BITMAPINFOHEADER {
                biSize: std::mem::size_of::<BITMAPINFOHEADER>() as u32,
                biWidth: width,
                biHeight: height,
                biPlanes: 1,
                biBitCount: 24,
                biCompression: BI_RGB.0,
                biSizeImage: 0,
                biXPelsPerMeter: 0,
                biYPelsPerMeter: 0,
                biClrUsed: 0,
                biClrImportant: 0,
            },
            bmiColors: [RGBQUAD {
                rgbBlue: 0,
                rgbGreen: 0,
                rgbRed: 0,
                rgbReserved: 0,
            }; 1],
        };

        let hdc = GetDC(HWND(0));
        let result = GetDIBits(
            hdc,
            hbitmap,
            0,
            height as u32,
            Some(pixel_data.as_mut_ptr() as *mut _),
            &mut bmi,
            DIB_RGB_COLORS,
        );
        ReleaseDC(HWND(0), hdc);

        if result == 0 {
            return Err("Failed to extract bitmap data".into());
        }

        // BMP stores pixels bottom-up; reverse rows to get top-down
        let mut flipped = Vec::with_capacity((width * height * 3) as usize);
        for row in (0..height).rev() {
            let start = row as usize * row_stride;
            flipped.extend_from_slice(&pixel_data[start..start + (width * 3) as usize]);
        }

        let mut png_data = Vec::new();
        let encoder = PngEncoder::new(&mut png_data);
        encoder
            .write_image(&flipped, width as u32, height as u32, ExtendedColorType::from(ColorType::Rgb8))
            .map_err(|e| format!("PNG encode failed: {}", e))?;

        Ok(png_data)
    }
}

pub(crate) fn capture_window(hwnd: HWND) -> Result<Vec<u8>, String> {
    unsafe {
        let mut rect = RECT::default();
        if GetWindowRect(hwnd, &mut rect).is_err() {
            return Err("Failed to get window rect".into());
        }

        let width = rect.right - rect.left;
        let height = rect.bottom - rect.top;

        let hdc_screen = GetDC(HWND(0)); // screen DC
        let hdc_mem = CreateCompatibleDC(hdc_screen);
        let hbitmap = CreateCompatibleBitmap(hdc_screen, width, height);
        let h_old = SelectObject(hdc_mem, HGDIOBJ(hbitmap.0));

        let res = PrintWindow(hwnd, hdc_mem, windows::Win32::Storage::Xps::PRINT_WINDOW_FLAGS(0));
        if res.as_bool() == false {
            return Err("PrintWindow failed".into());
        }

        SelectObject(hdc_mem, h_old);
        DeleteDC(hdc_mem);
        ReleaseDC(HWND(0), hdc_screen);

        let png_bytes = bitmap_to_png_bytes(hbitmap, width, height)?;
        DeleteObject(hbitmap);

        Ok(png_bytes)
    }
}