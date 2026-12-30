//! Compression codecs and streaming wrappers ported from Addax `core/compress/`
//! (`ZipCycleInputStream`, `ZipCycleOutputStream`, and `ExpandLzopInputStream` GPL-gap handling)
//! plus standard Addax storage codecs (`none`, `gzip`, `bzip2`, `xz`, `zstd`, `snappy`, `zip`).

use std::fmt;
use std::io::{self, Cursor, Read, Seek, Write};
use std::str::FromStr;

use bzip2::Compression as BzCompression;
use bzip2::read::MultiBzDecoder;
use bzip2::write::BzEncoder;
use flate2::Compression as GzCompression;
use flate2::read::MultiGzDecoder;
use flate2::write::GzEncoder;
use snap::read::FrameDecoder as SnappyFrameDecoder;
use snap::write::FrameEncoder as SnappyFrameEncoder;
use xz2::read::XzDecoder;
use xz2::write::XzEncoder;
use zip::write::SimpleFileOptions;
use zip::{CompressionMethod, ZipArchive, ZipWriter};

use crate::error::{Error, Result};

/// Supported (and explicitly rejected) Addax compression codecs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CompressionCodec {
    /// Uncompressed passthrough (`""` or `"none"`).
    None,
    /// GZIP (`"gz"` or `"gzip"`), supporting concatenated multi-member streams on read.
    Gzip,
    /// BZIP2 (`"bz2"` or `"bzip2"`), supporting concatenated multi-stream files on read.
    Bzip2,
    /// XZ / LZMA2 (`"xz"`), supporting concatenated multi-stream files on read.
    Xz,
    /// Zstandard (`"zstd"` or `"zstandard"`).
    Zstd,
    /// Snappy framed format (`"snappy"` or `"snappy-framed"`).
    Snappy,
    /// ZIP archive (`"zip"`) using Addax `ZipCycleInputStream` / `ZipCycleOutputStream` semantics.
    Zip,
    /// LZO (`"lzo"`) — explicitly rejected with [`Error::UnsupportedCodec`] due to GPL licensing.
    Lzo,
    /// LZOP (`"lzop"`) — explicitly rejected with [`Error::UnsupportedCodec`] due to GPL licensing.
    Lzop,
}

impl CompressionCodec {
    /// Parses an Addax compression codec identifier (case-insensitive).
    ///
    /// # Errors
    ///
    /// Returns [`Error::Config`] if `name` is not a recognized codec name.
    pub fn parse(name: &str) -> Result<Self> {
        match name.trim().to_ascii_lowercase().as_str() {
            "" | "none" => Ok(Self::None),
            "gz" | "gzip" => Ok(Self::Gzip),
            "bz2" | "bzip2" => Ok(Self::Bzip2),
            "xz" => Ok(Self::Xz),
            "zstd" | "zstandard" => Ok(Self::Zstd),
            "snappy" | "snappy-framed" | "snappy_framed" => Ok(Self::Snappy),
            "zip" => Ok(Self::Zip),
            "lzo" => Ok(Self::Lzo),
            "lzop" => Ok(Self::Lzop),
            other => Err(Error::Config(format!(
                "unknown compression codec '{other}'; supported codecs: none, gzip/gz, bzip2/bz2, xz, zstd, snappy/snappy-framed, zip"
            ))),
        }
    }

    /// Returns the canonical lowercase codec name.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::Gzip => "gzip",
            Self::Bzip2 => "bzip2",
            Self::Xz => "xz",
            Self::Zstd => "zstd",
            Self::Snappy => "snappy",
            Self::Zip => "zip",
            Self::Lzo => "lzo",
            Self::Lzop => "lzop",
        }
    }

    /// Returns the canonical filename suffix (including leading `.`) for this codec.
    #[must_use]
    pub const fn suffix(self) -> &'static str {
        match self {
            Self::None => "",
            Self::Gzip => ".gz",
            Self::Bzip2 => ".bz2",
            Self::Xz => ".xz",
            Self::Zstd => ".zst",
            Self::Snappy => ".snappy",
            Self::Zip => ".zip",
            Self::Lzo => ".lzo",
            Self::Lzop => ".lzop",
        }
    }
}

impl fmt::Display for CompressionCodec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for CompressionCodec {
    type Err = Error;

    fn from_str(s: &str) -> Result<Self> {
        Self::parse(s)
    }
}

/// Maps an optional Addax `compress` config value to its output file suffix,
/// mirroring `StorageWriterUtil.getCompressFileSuffix`.
#[must_use]
pub fn get_compress_file_suffix(compress: Option<&str>) -> &'static str {
    let Some(raw) = compress else {
        return "";
    };
    CompressionCodec::parse(raw).map_or("", CompressionCodec::suffix)
}

const GZIP_MAGIC: &[u8] = &[0x1F, 0x8B];
const BZIP2_MAGIC: &[u8] = b"BZh";
const XZ_MAGIC: &[u8] = &[0xFD, 0x37, 0x7A, 0x58, 0x5A, 0x00];
const ZSTD_MAGIC: &[u8] = &[0x28, 0xB5, 0x2F, 0xFD];
const SNAPPY_FRAMED_MAGIC: &[u8] = &[0xFF, 0x06, 0x00, 0x00, 0x73, 0x4E, 0x61, 0x50, 0x70, 0x59];
const ZIP_LOCAL_MAGIC: &[u8] = &[0x50, 0x4B, 0x03, 0x04];
const ZIP_EMPTY_MAGIC: &[u8] = &[0x50, 0x4B, 0x05, 0x06];
const ZIP_SPANNED_MAGIC: &[u8] = &[0x50, 0x4B, 0x07, 0x08];
const LZOP_MAGIC: &[u8] = &[0x89, 0x4C, 0x5A, 0x4F, 0x00, 0x0D, 0x0A, 0x1A, 0x0A];

/// Detects a [`CompressionCodec`] by inspecting leading magic bytes first, then falling back
/// to the file name extension when magic bytes do not match.
#[must_use]
pub fn detect_codec(magic_prefix: &[u8], file_name: Option<&str>) -> CompressionCodec {
    if magic_prefix.starts_with(GZIP_MAGIC) {
        return CompressionCodec::Gzip;
    }
    if magic_prefix.starts_with(BZIP2_MAGIC) {
        return CompressionCodec::Bzip2;
    }
    if magic_prefix.starts_with(XZ_MAGIC) {
        return CompressionCodec::Xz;
    }
    if magic_prefix.starts_with(ZSTD_MAGIC) {
        return CompressionCodec::Zstd;
    }
    if magic_prefix.starts_with(SNAPPY_FRAMED_MAGIC) {
        return CompressionCodec::Snappy;
    }
    if magic_prefix.starts_with(ZIP_LOCAL_MAGIC)
        || magic_prefix.starts_with(ZIP_EMPTY_MAGIC)
        || magic_prefix.starts_with(ZIP_SPANNED_MAGIC)
    {
        return CompressionCodec::Zip;
    }
    if magic_prefix.starts_with(LZOP_MAGIC) {
        return CompressionCodec::Lzop;
    }

    if let Some(name) = file_name {
        let lower = name.to_ascii_lowercase();
        if lower.ends_with(".gz") || lower.ends_with(".gzip") {
            return CompressionCodec::Gzip;
        }
        if lower.ends_with(".bz2") || lower.ends_with(".bzip2") {
            return CompressionCodec::Bzip2;
        }
        if lower.ends_with(".xz") {
            return CompressionCodec::Xz;
        }
        if lower.ends_with(".zst") || lower.ends_with(".zstd") {
            return CompressionCodec::Zstd;
        }
        if lower.ends_with(".snappy") || lower.ends_with(".sz") {
            return CompressionCodec::Snappy;
        }
        if lower.ends_with(".zip") {
            return CompressionCodec::Zip;
        }
        if lower.ends_with(".lzo") {
            return CompressionCodec::Lzo;
        }
        if lower.ends_with(".lzop") {
            return CompressionCodec::Lzop;
        }
    }

    CompressionCodec::None
}

fn unsupported_lzo_error(codec: CompressionCodec) -> Error {
    Error::UnsupportedCodec {
        codec: codec.as_str().to_owned(),
        reason: "LZO/LZOP is not supported in this pure-Rust Apache-2.0 build because upstream liblzo2 is GPL-licensed; use gzip, bzip2, xz, zstd, snappy, or zip instead".to_owned(),
    }
}

/// Multi-entry ZIP reader mirroring Addax `ZipCycleInputStream`.
///
/// Iterates through all entries in the archive in order, skips directory entries,
/// and concatenates the uncompressed byte streams of all regular file entries into
/// a single continuous [`Read`] stream without inserting separators between entries.
pub struct ZipCycleReader<R: Read + Seek> {
    archive: ZipArchive<R>,
    next_index: usize,
    current_buf: Vec<u8>,
    current_pos: usize,
}

impl<R: Read + Seek> ZipCycleReader<R> {
    /// Opens a ZIP archive for sequential multi-entry reading.
    ///
    /// # Errors
    ///
    /// Returns [`Error::CorruptStream`] if the input is not a valid ZIP archive.
    pub fn new(reader: R) -> Result<Self> {
        let archive = ZipArchive::new(reader).map_err(|err| Error::CorruptStream {
            codec: "zip".to_owned(),
            message: err.to_string(),
        })?;
        Ok(Self {
            archive,
            next_index: 0,
            current_buf: Vec::new(),
            current_pos: 0,
        })
    }

    /// Returns the total number of entries (including directories) in the ZIP archive.
    #[must_use]
    pub fn entry_count(&self) -> usize {
        self.archive.len()
    }

    fn load_next_entry(&mut self) -> io::Result<bool> {
        self.current_buf.clear();
        self.current_pos = 0;

        while self.next_index < self.archive.len() {
            let idx = self.next_index;
            self.next_index += 1;

            let mut entry = self
                .archive
                .by_index(idx)
                .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err))?;

            if entry.is_dir() {
                continue;
            }

            entry.read_to_end(&mut self.current_buf)?;
            if !self.current_buf.is_empty() {
                return Ok(true);
            }
        }

        Ok(false)
    }
}

impl<R: Read + Seek> Read for ZipCycleReader<R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if buf.is_empty() {
            return Ok(0);
        }

        if self.current_pos >= self.current_buf.len() && !self.load_next_entry()? {
            return Ok(0);
        }

        let remaining = &self.current_buf[self.current_pos..];
        let to_copy = remaining.len().min(buf.len());
        buf[..to_copy].copy_from_slice(&remaining[..to_copy]);
        self.current_pos += to_copy;
        Ok(to_copy)
    }
}

/// Single-entry ZIP writer mirroring Addax `ZipCycleOutputStream`.
///
/// Opens a single deflated entry named `entry_name` on construction, writes all
/// incoming bytes into that entry, and finalizes the archive on [`Self::finish`] or drop.
pub struct ZipCycleWriter<W: Write + Seek> {
    inner: Option<ZipWriter<W>>,
}

impl<W: Write + Seek> ZipCycleWriter<W> {
    /// Creates a new ZIP archive and immediately opens a single deflated entry named `entry_name`.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Io`] if writing the ZIP local file header fails.
    pub fn new(writer: W, entry_name: &str) -> Result<Self> {
        let mut zip = ZipWriter::new(writer);
        let options = SimpleFileOptions::default().compression_method(CompressionMethod::Deflated);
        zip.start_file(entry_name, options)
            .map_err(|err| Error::Io(io::Error::other(err)))?;
        Ok(Self { inner: Some(zip) })
    }

    /// Finishes the current entry and writes the ZIP central directory, returning the inner writer.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Io`] if finalizing the archive fails.
    pub fn finish(mut self) -> Result<W> {
        let Some(zip) = self.inner.take() else {
            return Err(Error::Io(io::Error::other("zip writer already finished")));
        };
        zip.finish().map_err(|err| Error::Io(io::Error::other(err)))
    }
}

impl<W: Write + Seek> Write for ZipCycleWriter<W> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        match self.inner.as_mut() {
            Some(zip) => zip.write(buf),
            None => Err(io::Error::other("zip writer already finished")),
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        match self.inner.as_mut() {
            Some(zip) => zip.flush(),
            None => Ok(()),
        }
    }
}

impl<W: Write + Seek> Drop for ZipCycleWriter<W> {
    fn drop(&mut self) {
        if let Some(zip) = self.inner.take() {
            let _ = zip.finish();
        }
    }
}

/// Internal adapter that allows writing a ZIP archive to any `W: Write` (without `Seek`)
/// by buffering the archive in memory and emitting it on drop.
struct BufferedZipWriter<W: Write> {
    target: W,
    zip: Option<ZipCycleWriter<Cursor<Vec<u8>>>>,
}

impl<W: Write> BufferedZipWriter<W> {
    fn new(target: W, entry_name: &str) -> Result<Self> {
        let zip = ZipCycleWriter::new(Cursor::new(Vec::new()), entry_name)?;
        Ok(Self {
            target,
            zip: Some(zip),
        })
    }
}

impl<W: Write> Write for BufferedZipWriter<W> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        match self.zip.as_mut() {
            Some(zip) => zip.write(buf),
            None => Err(io::Error::other("buffered zip writer already finalized")),
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        match self.zip.as_mut() {
            Some(zip) => zip.flush(),
            None => self.target.flush(),
        }
    }
}

impl<W: Write> Drop for BufferedZipWriter<W> {
    fn drop(&mut self) {
        if let Some(zip) = self.zip.take()
            && let Ok(cursor) = zip.finish()
        {
            let _ = self.target.write_all(&cursor.into_inner());
            let _ = self.target.flush();
        }
    }
}

/// Compresses `input` in memory using `codec` (using `"data"` as the entry name for [`CompressionCodec::Zip`]).
///
/// # Errors
///
/// Returns [`Error::UnsupportedCodec`] for `lzo`/`lzop`, or [`Error::Io`] on encoding failure.
pub fn compress_bytes(codec: CompressionCodec, input: &[u8]) -> Result<Vec<u8>> {
    compress_bytes_with_name(codec, input, "data")
}

/// Compresses `input` in memory using `codec`, naming the ZIP entry `entry_name` when `codec` is [`CompressionCodec::Zip`].
///
/// # Errors
///
/// Returns [`Error::UnsupportedCodec`] for `lzo`/`lzop`, or [`Error::Io`] on encoding failure.
pub fn compress_bytes_with_name(
    codec: CompressionCodec,
    input: &[u8],
    entry_name: &str,
) -> Result<Vec<u8>> {
    match codec {
        CompressionCodec::None => Ok(input.to_vec()),
        CompressionCodec::Gzip => {
            let mut encoder = GzEncoder::new(Vec::new(), GzCompression::default());
            encoder.write_all(input)?;
            Ok(encoder.finish()?)
        }
        CompressionCodec::Bzip2 => {
            let mut encoder = BzEncoder::new(Vec::new(), BzCompression::default());
            encoder.write_all(input)?;
            Ok(encoder.finish()?)
        }
        CompressionCodec::Xz => {
            let mut encoder = XzEncoder::new(Vec::new(), 6);
            encoder.write_all(input)?;
            Ok(encoder.finish()?)
        }
        CompressionCodec::Zstd => {
            let mut encoder = zstd::stream::write::Encoder::new(Vec::new(), 0)?;
            encoder.write_all(input)?;
            Ok(encoder.finish()?)
        }
        CompressionCodec::Snappy => {
            let mut encoder = SnappyFrameEncoder::new(Vec::new());
            encoder.write_all(input)?;
            encoder
                .into_inner()
                .map_err(|err| Error::Io(err.into_error()))
        }
        CompressionCodec::Zip => {
            let mut writer = ZipCycleWriter::new(Cursor::new(Vec::new()), entry_name)?;
            writer.write_all(input)?;
            Ok(writer.finish()?.into_inner())
        }
        CompressionCodec::Lzo | CompressionCodec::Lzop => Err(unsupported_lzo_error(codec)),
    }
}

/// Decompresses `input` in memory using `codec`.
///
/// # Errors
///
/// Returns [`Error::UnsupportedCodec`] for `lzo`/`lzop`, or [`Error::CorruptStream`] if the
/// payload cannot be decoded by `codec`.
pub fn decompress_bytes(codec: CompressionCodec, input: &[u8]) -> Result<Vec<u8>> {
    match codec {
        CompressionCodec::None => Ok(input.to_vec()),
        CompressionCodec::Lzo | CompressionCodec::Lzop => Err(unsupported_lzo_error(codec)),
        _ => {
            let mut reader = decompress_reader(codec, Cursor::new(input))?;
            let mut out = Vec::new();
            reader
                .read_to_end(&mut out)
                .map_err(|err| Error::CorruptStream {
                    codec: codec.as_str().to_owned(),
                    message: err.to_string(),
                })?;
            Ok(out)
        }
    }
}

/// Wraps `reader` in a streaming decompressor for `codec`.
///
/// Note: For [`CompressionCodec::Zip`], because ZIP central directory parsing requires `Seek`,
/// the stream is buffered into memory and wrapped in [`ZipCycleReader`].
///
/// # Errors
///
/// Returns [`Error::UnsupportedCodec`] for `lzo`/`lzop`, [`Error::CorruptStream`] if header
/// validation fails immediately, or [`Error::Io`] on underlying read errors.
pub fn decompress_reader<'a, R: Read + 'a>(
    codec: CompressionCodec,
    mut reader: R,
) -> Result<Box<dyn Read + 'a>> {
    match codec {
        CompressionCodec::None => Ok(Box::new(reader)),
        CompressionCodec::Gzip => Ok(Box::new(MultiGzDecoder::new(reader))),
        CompressionCodec::Bzip2 => Ok(Box::new(MultiBzDecoder::new(reader))),
        CompressionCodec::Xz => Ok(Box::new(XzDecoder::new_multi_decoder(reader))),
        CompressionCodec::Zstd => {
            let decoder =
                zstd::stream::read::Decoder::new(reader).map_err(|err| Error::CorruptStream {
                    codec: "zstd".to_owned(),
                    message: err.to_string(),
                })?;
            Ok(Box::new(decoder))
        }
        CompressionCodec::Snappy => Ok(Box::new(SnappyFrameDecoder::new(reader))),
        CompressionCodec::Zip => {
            let mut raw = Vec::new();
            reader.read_to_end(&mut raw)?;
            let cycle = ZipCycleReader::new(Cursor::new(raw))?;
            Ok(Box::new(cycle))
        }
        CompressionCodec::Lzo | CompressionCodec::Lzop => Err(unsupported_lzo_error(codec)),
    }
}

/// Wraps `writer` in a streaming compressor for `codec`.
///
/// The returned boxed writer finalizes the compressed stream when dropped.
///
/// # Errors
///
/// Returns [`Error::UnsupportedCodec`] for `lzo`/`lzop`, or [`Error::Io`] on encoder init failure.
pub fn compress_writer<'a, W: Write + 'a>(
    codec: CompressionCodec,
    writer: W,
) -> Result<Box<dyn Write + 'a>> {
    match codec {
        CompressionCodec::None => Ok(Box::new(writer)),
        CompressionCodec::Gzip => Ok(Box::new(GzEncoder::new(writer, GzCompression::default()))),
        CompressionCodec::Bzip2 => Ok(Box::new(BzEncoder::new(writer, BzCompression::default()))),
        CompressionCodec::Xz => Ok(Box::new(XzEncoder::new(writer, 6))),
        CompressionCodec::Zstd => {
            let encoder = zstd::stream::write::Encoder::new(writer, 0)?;
            Ok(Box::new(encoder.auto_finish()))
        }
        CompressionCodec::Snappy => Ok(Box::new(SnappyFrameEncoder::new(writer))),
        CompressionCodec::Zip => Ok(Box::new(BufferedZipWriter::new(writer, "data")?)),
        CompressionCodec::Lzo | CompressionCodec::Lzop => Err(unsupported_lzo_error(codec)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::ErrorKind;

    const SAMPLE_PAYLOAD: &[u8] =
        b"id,name,score\n1,alice,98.5\n2,bob,87.0\n3,\xe5\xbc\xa0\xe4\xb8\x89,99.9\n";

    #[test]
    fn codec_parse_aliases_and_suffixes() {
        assert_eq!(
            CompressionCodec::parse("").ok(),
            Some(CompressionCodec::None)
        );
        assert_eq!(
            CompressionCodec::parse("NONE").ok(),
            Some(CompressionCodec::None)
        );
        assert_eq!(
            CompressionCodec::parse("gz").ok(),
            Some(CompressionCodec::Gzip)
        );
        assert_eq!(
            CompressionCodec::parse("GZIP").ok(),
            Some(CompressionCodec::Gzip)
        );
        assert_eq!(
            CompressionCodec::parse("bz2").ok(),
            Some(CompressionCodec::Bzip2)
        );
        assert_eq!(
            CompressionCodec::parse("bzip2").ok(),
            Some(CompressionCodec::Bzip2)
        );
        assert_eq!(
            CompressionCodec::parse("xz").ok(),
            Some(CompressionCodec::Xz)
        );
        assert_eq!(
            CompressionCodec::parse("zstd").ok(),
            Some(CompressionCodec::Zstd)
        );
        assert_eq!(
            CompressionCodec::parse("zstandard").ok(),
            Some(CompressionCodec::Zstd)
        );
        assert_eq!(
            CompressionCodec::parse("snappy").ok(),
            Some(CompressionCodec::Snappy)
        );
        assert_eq!(
            CompressionCodec::parse("snappy-framed").ok(),
            Some(CompressionCodec::Snappy)
        );
        assert_eq!(
            CompressionCodec::parse("zip").ok(),
            Some(CompressionCodec::Zip)
        );
        assert_eq!(
            CompressionCodec::parse("lzo").ok(),
            Some(CompressionCodec::Lzo)
        );
        assert_eq!(
            CompressionCodec::parse("lzop").ok(),
            Some(CompressionCodec::Lzop)
        );

        let err = CompressionCodec::parse("brotli");
        assert!(err.is_err());
        assert_eq!(err.err().map(|e| e.kind()), Some(ErrorKind::ConfigError));

        assert_eq!(get_compress_file_suffix(None), "");
        assert_eq!(get_compress_file_suffix(Some("gzip")), ".gz");
        assert_eq!(get_compress_file_suffix(Some("bz2")), ".bz2");
        assert_eq!(get_compress_file_suffix(Some("xz")), ".xz");
        assert_eq!(get_compress_file_suffix(Some("zstd")), ".zst");
        assert_eq!(get_compress_file_suffix(Some("snappy")), ".snappy");
        assert_eq!(get_compress_file_suffix(Some("zip")), ".zip");
        assert_eq!(get_compress_file_suffix(Some("lzop")), ".lzop");
    }

    #[test]
    fn round_trip_all_supported_codecs() -> Result<()> {
        let codecs = [
            CompressionCodec::None,
            CompressionCodec::Gzip,
            CompressionCodec::Bzip2,
            CompressionCodec::Xz,
            CompressionCodec::Zstd,
            CompressionCodec::Snappy,
            CompressionCodec::Zip,
        ];

        for codec in codecs {
            let encoded = compress_bytes(codec, SAMPLE_PAYLOAD)?;
            let decoded = decompress_bytes(codec, &encoded)?;
            assert_eq!(decoded, SAMPLE_PAYLOAD, "round-trip mismatch for {codec}");

            if codec != CompressionCodec::None {
                assert_eq!(
                    detect_codec(&encoded, None),
                    codec,
                    "magic auto-detection failed for {codec}"
                );
            }
        }
        Ok(())
    }

    #[test]
    fn streaming_compress_writer_and_decompress_reader_round_trip() -> Result<()> {
        let codecs = [
            CompressionCodec::None,
            CompressionCodec::Gzip,
            CompressionCodec::Bzip2,
            CompressionCodec::Xz,
            CompressionCodec::Zstd,
            CompressionCodec::Snappy,
            CompressionCodec::Zip,
        ];

        for codec in codecs {
            let mut buf = Vec::new();
            {
                let mut writer = compress_writer(codec, &mut buf)?;
                writer.write_all(SAMPLE_PAYLOAD)?;
            }

            let mut reader = decompress_reader(codec, Cursor::new(&buf))?;
            let mut out = Vec::new();
            reader.read_to_end(&mut out)?;
            assert_eq!(
                out, SAMPLE_PAYLOAD,
                "streaming round-trip mismatch for {codec}"
            );
        }
        Ok(())
    }

    #[test]
    fn multi_member_gzip_and_bzip2_concatenation() -> Result<()> {
        for codec in [
            CompressionCodec::Gzip,
            CompressionCodec::Bzip2,
            CompressionCodec::Xz,
        ] {
            let part1 = compress_bytes(codec, b"hello ")?;
            let part2 = compress_bytes(codec, b"world!")?;
            let mut combined = part1;
            combined.extend_from_slice(&part2);

            let decoded = decompress_bytes(codec, &combined)?;
            assert_eq!(
                decoded, b"hello world!",
                "multi-member mismatch for {codec}"
            );
        }
        Ok(())
    }

    #[test]
    fn zip_cycle_reader_skips_directories_and_concatenates_without_newline() -> Result<()> {
        let mut raw = Cursor::new(Vec::new());
        {
            let mut zip = ZipWriter::new(&mut raw);
            let opts = SimpleFileOptions::default().compression_method(CompressionMethod::Deflated);
            assert!(zip.add_directory("subdir/", opts).is_ok());
            assert!(zip.start_file("subdir/part1.txt", opts).is_ok());
            assert!(zip.write_all(b"alpha").is_ok());
            assert!(zip.start_file("empty.txt", opts).is_ok());
            assert!(zip.start_file("part2.txt", opts).is_ok());
            assert!(zip.write_all(b"beta").is_ok());
            assert!(zip.finish().is_ok());
        }

        let archive_bytes = raw.into_inner();
        let mut reader = ZipCycleReader::new(Cursor::new(archive_bytes))?;
        assert_eq!(reader.entry_count(), 4);

        let mut output = Vec::new();
        reader.read_to_end(&mut output)?;
        assert_eq!(output, b"alphabeta");
        Ok(())
    }

    #[test]
    fn zip_cycle_writer_preserves_entry_name() -> Result<()> {
        let mut writer = ZipCycleWriter::new(Cursor::new(Vec::new()), "report.csv")?;
        writer.write_all(b"a,b\n1,2\n")?;
        let cursor = writer.finish()?;

        let mut archive = ZipArchive::new(cursor).map_err(|err| Error::CorruptStream {
            codec: "zip".to_owned(),
            message: err.to_string(),
        })?;
        assert_eq!(archive.len(), 1);
        let mut entry = archive.by_index(0).map_err(|err| Error::CorruptStream {
            codec: "zip".to_owned(),
            message: err.to_string(),
        })?;
        assert_eq!(entry.name(), "report.csv");
        let mut text = String::new();
        entry.read_to_string(&mut text)?;
        assert_eq!(text, "a,b\n1,2\n");
        Ok(())
    }

    #[test]
    fn corrupt_payloads_return_corrupt_stream_error() {
        let garbage = b"this is definitely not a valid compressed payload 1234567890";
        let codecs = [
            CompressionCodec::Gzip,
            CompressionCodec::Bzip2,
            CompressionCodec::Xz,
            CompressionCodec::Zstd,
            CompressionCodec::Snappy,
            CompressionCodec::Zip,
        ];

        for codec in codecs {
            let err = decompress_bytes(codec, garbage);
            assert!(err.is_err(), "expected error for corrupt {codec}");
            assert_eq!(
                err.err().map(|e| e.kind()),
                Some(ErrorKind::CorruptStream),
                "expected CorruptStream for {codec}"
            );
        }
    }

    #[test]
    fn lzo_and_lzop_return_explicit_unsupported_codec_error() {
        for codec in [CompressionCodec::Lzo, CompressionCodec::Lzop] {
            let comp_err = compress_bytes(codec, b"abc");
            let decomp_err = decompress_bytes(codec, b"abc");

            for res in [comp_err, decomp_err] {
                assert!(res.is_err(), "expected UnsupportedCodec for {codec}");
                if let Err(err) = res {
                    assert_eq!(err.kind(), ErrorKind::UnsupportedCodec);
                    assert_eq!(err.addax_code(), "CONFIG_ERROR");
                    assert!(
                        err.to_string().contains("GPL"),
                        "error message should explain GPL gap: {err}"
                    );
                }
            }
        }
    }

    #[test]
    fn detect_codec_magic_and_extension_fallback() {
        assert_eq!(detect_codec(LZOP_MAGIC, None), CompressionCodec::Lzop);
        assert_eq!(
            detect_codec(b"plain text", Some("archive.lzo")),
            CompressionCodec::Lzo
        );
        assert_eq!(
            detect_codec(b"plain text", Some("archive.lzop")),
            CompressionCodec::Lzop
        );
        assert_eq!(
            detect_codec(b"plain text", Some("data.CSV.GZ")),
            CompressionCodec::Gzip
        );
        assert_eq!(
            detect_codec(b"plain text", Some("data.txt")),
            CompressionCodec::None
        );
    }
}
