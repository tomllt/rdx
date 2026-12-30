//! File discovery, glob expansion, task splitting, unique middle-name generation,
//! and compression helpers ported from `com.wgzhao.addax.storage.util.FileHelper`.

use std::collections::BTreeSet;
use std::collections::hash_map::RandomState;
use std::env;
use std::fs::{self, File};
use std::hash::{BuildHasher, Hasher};
use std::io::{self, Cursor, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use chrono::Local;
use encoding_rs::EncoderResult;
use glob::Pattern;
use rdx_compress_gen::compress::{
    CompressionCodec, ZipCycleWriter, compress_writer, decompress_reader, detect_codec,
    get_compress_file_suffix,
};
use rdx_core_types::{AddaxException, ErrorCode};

use crate::traits::{StorageLogger, compress_err_to_addax, resolve_encoding};

const LOGGER_NAME: &str = "FileHelper";
const MIDDLE_NAME_ALPHABET: &[u8] = b"0123456789abcdefghmnpqrstuvwxyz";
static MIDDLE_NAME_COUNTER: AtomicU64 = AtomicU64::new(0);

/// Utility namespace mirroring `com.wgzhao.addax.storage.util.FileHelper`.
pub struct FileHelper;

impl FileHelper {
    /// Discovers source files from exact paths, directories (recursive sorted discovery),
    /// and glob patterns (`*`, `?`, `**`), optionally filtering out paths matching `exclude_pattern`.
    ///
    /// Logs `"Total source files to process: {n}"` under logger `"FileHelper"`.
    #[must_use]
    pub fn build_source_targets(
        paths: &[String],
        exclude_pattern: Option<&str>,
        logger: &dyn StorageLogger,
    ) -> Vec<String> {
        if paths.is_empty() {
            logger.info(LOGGER_NAME, "No directories specified for source targets");
            return Vec::new();
        }

        let exclude = exclude_pattern
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .and_then(|pat| Pattern::new(pat).ok());

        let mut discovered = BTreeSet::new();

        for each_path in paths {
            let trimmed = each_path.trim();
            if trimmed.is_empty() {
                continue;
            }

            if trimmed.contains('*') || trimmed.contains('?') {
                let keep_dot_slash = trimmed.starts_with("./");
                match glob::glob(trimmed) {
                    Ok(entries) => {
                        for entry in entries.flatten() {
                            if entry.is_file() {
                                let preserved = if keep_dot_slash
                                    && entry.is_relative()
                                    && !entry.starts_with(".")
                                {
                                    Path::new(".").join(&entry)
                                } else {
                                    entry
                                };
                                let abs = to_absolute_path_string(&preserved);
                                if !is_excluded(&preserved, &abs, exclude.as_ref()) {
                                    discovered.insert(abs);
                                }
                            }
                        }
                    }
                    Err(err) => {
                        logger.error(
                            LOGGER_NAME,
                            &format!("Failed to list files with wildcard path: {trimmed}: {err}"),
                        );
                    }
                }
            } else {
                let path_obj = Path::new(trimmed);
                if path_obj.is_dir() {
                    collect_dir_recursive(path_obj, exclude.as_ref(), &mut discovered, logger);
                } else if path_obj.is_file() {
                    let abs = to_absolute_path_string(path_obj);
                    if !is_excluded(path_obj, &abs, exclude.as_ref()) {
                        discovered.insert(abs);
                    }
                } else {
                    logger.warn(LOGGER_NAME, &format!("Path does not exist: {trimmed}"));
                }
            }
        }

        let result: Vec<String> = discovered.into_iter().collect();
        logger.info(
            LOGGER_NAME,
            &format!("Total source files to process: {}", result.len()),
        );
        result
    }

    /// Splits `source_list` into at most `advice_number` balanced contiguous sublists.
    #[must_use]
    pub fn split_source_files<T: Clone>(source_list: &[T], advice_number: usize) -> Vec<Vec<T>> {
        if source_list.is_empty() {
            return Vec::new();
        }

        let effective_advice = advice_number.max(1);
        let actual_splits = effective_advice.min(source_list.len());
        let avg_len = source_list.len() / actual_splits;
        let remainder = source_list.len() % actual_splits;

        let mut splits = Vec::with_capacity(actual_splits);
        let mut start = 0;
        for i in 0..actual_splits {
            let len = avg_len + usize::from(i < remainder);
            let end = start + len;
            splits.push(source_list[start..end].to_vec());
            start = end;
        }
        splits
    }

    /// Generates a unique file middle name in format `yyyyMMdd_HHmmss_SSS_<8chars>`
    /// using Addax's 31-character alphabet (`0-9`, `a-h`, `m-n`, `p-z`).
    #[must_use]
    pub fn generate_file_middle_name() -> String {
        let timestamp = Local::now().format("%Y%m%d_%H%M%S_%3f");
        let seq = MIDDLE_NAME_COUNTER.fetch_add(1, Ordering::Relaxed);
        let state = RandomState::new();
        let mut hasher = state.build_hasher();
        hasher.write_u64(seq);
        let mut seed = hasher.finish();

        let mut suffix = String::with_capacity(8);
        let alphabet_len = MIDDLE_NAME_ALPHABET.len() as u64;
        for _ in 0..8 {
            // SplitMix64 step for uniform distribution across all 8 characters
            seed = seed.wrapping_add(0x9E37_79B9_7F4A_7C15);
            let mut z = seed;
            z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
            z ^= z >> 31;
            let idx = (z % alphabet_len) as usize;
            suffix.push(char::from(MIDDLE_NAME_ALPHABET[idx]));
        }
        format!("{timestamp}_{suffix}")
    }

    /// Returns the file suffix for the given compression algorithm, delegating to
    /// `rdx_compress_gen::compress::get_compress_file_suffix`.
    #[must_use]
    pub fn get_compress_file_suffix(compress: Option<&str>) -> &'static str {
        get_compress_file_suffix(compress)
    }

    /// Detects the compression codec from leading magic bytes and optional filename extension,
    /// delegating to `rdx_compress_gen::compress::detect_codec`.
    #[must_use]
    pub fn detect_compression(magic_prefix: &[u8], file_name: Option<&str>) -> CompressionCodec {
        detect_codec(magic_prefix, file_name)
    }

    /// Wraps `reader` in a streaming decompressor.
    ///
    /// When `compress` is `None` or blank, leading magic bytes (plus `file_name` suffix fallback)
    /// are inspected automatically. Explicit `lzo`/`lzop` (or auto-detected `.lzo`/`.lzop`)
    /// returns `ErrorCode::ConfigError` via `rdx-compress-gen`.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] on unsupported codec, corrupt stream, or I/O failure.
    pub fn open_decompressed_reader<'a, R: Read + 'a>(
        mut reader: R,
        compress: Option<&str>,
        file_name: Option<&str>,
    ) -> Result<Box<dyn Read + 'a>, AddaxException> {
        let trimmed_compress = compress.map(str::trim).filter(|s| !s.is_empty());

        if let Some(name) = trimmed_compress {
            let codec = CompressionCodec::parse(name).map_err(|err| {
                AddaxException::new(
                    ErrorCode::NotSupportType,
                    format!("The compress algorithm [{name}] is unsupported yet: {err}"),
                )
            })?;
            return decompress_reader(codec, reader).map_err(compress_err_to_addax);
        }

        // Auto-detect from up to 16 leading magic bytes without losing them.
        let mut prefix = [0u8; 16];
        let mut filled = 0;
        while filled < prefix.len() {
            match reader.read(&mut prefix[filled..]) {
                Ok(0) => break,
                Ok(n) => filled += n,
                Err(err) if err.kind() == io::ErrorKind::Interrupted => {}
                Err(err) => {
                    return Err(AddaxException::new(
                        ErrorCode::IoError,
                        format!("Failed to read compression header: {err}"),
                    ));
                }
            }
        }

        let codec = detect_codec(&prefix[..filled], file_name);
        let chained = Cursor::new(prefix[..filled].to_vec()).chain(reader);
        decompress_reader(codec, chained).map_err(compress_err_to_addax)
    }

    /// Wraps `writer` in a streaming compressor for `compress`.
    ///
    /// When `compress` is `"zip"` and `entry_name` is provided, the single ZIP entry is named
    /// `entry_name` (matching Addax's `ZipCycleOutputStream`). For `lzo`/`lzop`, returns
    /// `ErrorCode::ConfigError`.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] on unsupported codec or encoder initialization failure.
    pub fn open_compressed_writer<'a, W: Write + 'a>(
        writer: W,
        compress: Option<&str>,
        entry_name: Option<&str>,
    ) -> Result<Box<dyn Write + 'a>, AddaxException> {
        let trimmed = compress.map(str::trim).filter(|s| !s.is_empty());
        let Some(name) = trimmed else {
            return Ok(Box::new(writer));
        };

        let codec = CompressionCodec::parse(name).map_err(|err| {
            AddaxException::new(
                ErrorCode::NotSupportType,
                format!("Unsupported compression algorithm: {name}: {err}"),
            )
        })?;

        if codec == CompressionCodec::Zip
            && let Some(entry) = entry_name
        {
            let zip_writer = NamedZipWriter::new(writer, entry).map_err(compress_err_to_addax)?;
            return Ok(Box::new(zip_writer));
        }

        compress_writer(codec, writer).map_err(compress_err_to_addax)
    }

    /// Opens a file on disk, decompresses it (auto-detecting if `compress` is blank),
    /// and decodes its contents to a UTF-8 `String` using `encoding`.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] on missing file, unsupported encoding/codec, or I/O error.
    pub fn read_file_to_string(
        path: &Path,
        compress: Option<&str>,
        encoding: &str,
    ) -> Result<String, AddaxException> {
        let file = File::open(path).map_err(|err| {
            let code = if err.kind() == io::ErrorKind::NotFound {
                ErrorCode::ConfigError
            } else {
                ErrorCode::IoError
            };
            AddaxException::new(
                code,
                format!("Failed to open file [{}]: {err}", path.display()),
            )
        })?;
        let file_name = path.to_string_lossy();
        Self::read_stream_to_string(file, Some(file_name.as_ref()), compress, encoding)
    }

    /// Decompresses `reader` and decodes its bytes using `encoding` into a UTF-8 `String`.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] on unsupported encoding/codec or I/O error.
    pub fn read_stream_to_string<R: Read>(
        reader: R,
        file_name: Option<&str>,
        compress: Option<&str>,
        encoding: &str,
    ) -> Result<String, AddaxException> {
        let enc = resolve_encoding(encoding)?;
        let mut decompressed = Self::open_decompressed_reader(reader, compress, file_name)?;
        let mut raw_bytes = Vec::new();
        decompressed.read_to_end(&mut raw_bytes).map_err(|err| {
            AddaxException::new(
                ErrorCode::IoError,
                format!(
                    "Failed to read stream [{}]: {err}",
                    file_name.unwrap_or("<stream>")
                ),
            )
        })?;

        let (decoded, _) = enc.decode_without_bom_handling(&raw_bytes);
        Ok(decoded.into_owned())
    }

    /// Encodes a UTF-8 string into bytes using `encoding`.
    /// Unmappable characters are replaced with `'?'`, matching Java `OutputStreamWriter`.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] with `ErrorCode::NotSupportType` if `encoding` is unsupported.
    pub fn encode_string(text: &str, encoding: &str) -> Result<Vec<u8>, AddaxException> {
        let enc = resolve_encoding(encoding)?;
        if std::ptr::eq(enc, encoding_rs::UTF_8) {
            return Ok(text.as_bytes().to_vec());
        }

        let mut encoder = enc.new_encoder();
        let mut out = Vec::with_capacity(text.len());
        let mut buf = [0u8; 512];
        let mut remaining = text;

        loop {
            let (result, read, written) =
                encoder.encode_from_utf8_without_replacement(remaining, &mut buf, true);
            out.extend_from_slice(&buf[..written]);
            remaining = &remaining[read..];
            match result {
                EncoderResult::InputEmpty => break,
                EncoderResult::OutputFull => {}
                EncoderResult::Unmappable(_) => {
                    out.push(b'?');
                }
            }
        }
        Ok(out)
    }
}

/// Internal ZIP writer wrapper that preserves an explicit entry name when writing to any `Write`.
struct NamedZipWriter<W: Write> {
    target: W,
    zip: Option<ZipCycleWriter<Cursor<Vec<u8>>>>,
}

impl<W: Write> NamedZipWriter<W> {
    fn new(target: W, entry_name: &str) -> rdx_compress_gen::Result<Self> {
        let zip = ZipCycleWriter::new(Cursor::new(Vec::new()), entry_name)?;
        Ok(Self {
            target,
            zip: Some(zip),
        })
    }
}

impl<W: Write> Write for NamedZipWriter<W> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        match self.zip.as_mut() {
            Some(zip) => zip.write(buf),
            None => Err(io::Error::other("zip writer already finalized")),
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        match self.zip.as_mut() {
            Some(zip) => zip.flush(),
            None => self.target.flush(),
        }
    }
}

impl<W: Write> Drop for NamedZipWriter<W> {
    fn drop(&mut self) {
        if let Some(zip) = self.zip.take()
            && let Ok(cursor) = zip.finish()
        {
            let _ = self.target.write_all(&cursor.into_inner());
            let _ = self.target.flush();
        }
    }
}

fn to_absolute_path_string(path: &Path) -> String {
    let abs: PathBuf = if path.is_absolute() {
        path.to_path_buf()
    } else if let Ok(cwd) = env::current_dir() {
        cwd.join(path)
    } else {
        path.to_path_buf()
    };
    abs.to_string_lossy().into_owned()
}

fn is_excluded(path: &Path, abs_str: &str, exclude: Option<&Pattern>) -> bool {
    let Some(pat) = exclude else {
        return false;
    };
    if pat.matches(abs_str) {
        return true;
    }
    if let Some(name) = path.file_name().and_then(|n| n.to_str())
        && pat.matches(name)
    {
        return true;
    }
    false
}

fn collect_dir_recursive(
    dir: &Path,
    exclude: Option<&Pattern>,
    out: &mut BTreeSet<String>,
    logger: &dyn StorageLogger,
) {
    let read_dir = match fs::read_dir(dir) {
        Ok(rd) => rd,
        Err(err) => {
            logger.error(
                LOGGER_NAME,
                &format!("Failed to read directory [{}]: {err}", dir.display()),
            );
            return;
        }
    };

    let mut entries: Vec<PathBuf> = read_dir
        .filter_map(Result::ok)
        .map(|entry| entry.path())
        .collect();
    entries.sort();

    for entry in entries {
        if entry.is_dir() {
            collect_dir_recursive(&entry, exclude, out, logger);
        } else if entry.is_file() {
            let abs = to_absolute_path_string(&entry);
            if !is_excluded(&entry, &abs, exclude) {
                out.insert(abs);
            }
        }
    }
}
