// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

use std::io::{
    self,
    Seek,
    SeekFrom,
    Write,
};

use crate::Result;

/// An output an encode can go back in, to rewrite a header once it knows what follows.
pub trait WriteSeek: Write + Seek + Send {}

impl<T: Write + Seek + Send> WriteSeek for T {}

pub(crate) enum Destination {
    Stream(Box<dyn Write + Send>),
    Seekable(Box<dyn WriteSeek>),
}

/// Where a muxer writes its bytes, in order, and goes back to rewrite a header where the
/// output allows it.
pub(crate) struct ByteSink {
    destination: Destination,
    position: u64,
    end: u64,
    streaming: bool,
}

impl ByteSink {
    pub(crate) fn new(destination: Destination, streaming: bool) -> Self {
        Self {
            destination,
            position: 0,
            end: 0,
            streaming,
        }
    }

    fn seekable(&self) -> bool {
        matches!(self.destination, Destination::Seekable(_))
    }

    /// Whether bytes written can be replaced by bytes that decode otherwise: the output can
    /// seek, and is not read as it is written.
    pub(crate) fn rewritable(&self) -> bool {
        !self.streaming && self.seekable()
    }

    pub(crate) fn write_all(&mut self, buf: &[u8]) -> Result<()> {
        match &mut self.destination {
            Destination::Stream(writer) => writer.write_all(buf)?,
            Destination::Seekable(writer) => writer.write_all(buf)?,
        }
        self.position += buf.len() as u64;
        self.end = self.end.max(self.position);
        Ok(())
    }

    /// Moves to `position`, which is at most the end written. `false` when the output can't
    /// seek, which leaves it where it was.
    fn seek_to(&mut self, position: u64) -> Result<bool> {
        let Destination::Seekable(writer) = &mut self.destination else {
            return Ok(false);
        };
        writer.seek(SeekFrom::Start(position))?;
        self.position = position;
        Ok(true)
    }

    /// Writes `bytes` over what was written at `position`, then returns to the end, even in an
    /// output read as it is written: they are to decode as what they replace, such as a
    /// header's count of what follows, which a reader of the earlier bytes goes without.
    /// `false` when the output can't seek.
    pub(crate) fn rewrite_at(&mut self, position: u64, bytes: &[u8]) -> Result<bool> {
        let end = self.end;
        if !self.seek_to(position)? {
            return Ok(false);
        }
        self.write_all(bytes)?;
        self.seek_to(end)?;
        Ok(true)
    }

    pub(crate) fn finish(&mut self) -> Result<()> {
        match &mut self.destination {
            Destination::Stream(writer) => writer.flush()?,
            Destination::Seekable(writer) => writer.flush()?,
        }
        Ok(())
    }
}

/// Seeks within the bytes written, of an output that can seek.
impl Seek for ByteSink {
    fn seek(&mut self, to: SeekFrom) -> io::Result<u64> {
        let position = match to {
            SeekFrom::Start(position) => Some(position),
            SeekFrom::Current(by) => self.position.checked_add_signed(by),
            SeekFrom::End(by) => self.end.checked_add_signed(by),
        }
        .filter(|&position| position <= self.end)
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "seek outside the output"))?;
        match self.seek_to(position).map_err(io::Error::other)? {
            true => Ok(position),
            false => Err(io::ErrorKind::Unsupported.into()),
        }
    }
}

impl Write for ByteSink {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.write_all(buf).map_err(io::Error::other)?;
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
