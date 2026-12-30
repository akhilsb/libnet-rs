use std::io;
use tokio_util::codec::{LengthDelimitedCodec, Decoder, Encoder};
use bytes::{Bytes, BytesMut};
use crate::Message;

/// A frame above this size gives its memory back after it is decoded.
const LARGE_FRAME: usize = 64 * 1024;

/// Encoding and decoding messages on the network
pub struct Decodec<O> (pub LengthDelimitedCodec, std::marker::PhantomData<O>);
impl<O> Decodec<O> {
    pub fn new() -> Self {
        let mut length_codec = LengthDelimitedCodec::new();
        length_codec.set_max_frame_length(400* 1_024  * 1_024 * 1_024);
        Decodec(length_codec,std::marker::PhantomData::<O>)
    }
}

impl<O> Default for Decodec<O> {
    fn default() -> Self {
        Self::new()
    }
}

impl<Msg> Decoder for Decodec<Msg> 
where 
    Msg: Message,
{
    type Item = Msg;
    type Error = io::Error;

    fn decode(&mut self, src: &mut BytesMut) -> Result<Option<Self::Item>, Self::Error> {
        let Some(in_data) = self.0.decode(src)? else {
            return Ok(None);
        };
        // `src` shares the memory of the frame and keeps it for later frames.
        // Without a copy, each connection holds the size of its largest message
        // until it closes.
        if in_data.len() > LARGE_FRAME && src.len() <= LARGE_FRAME {
            *src = BytesMut::from(&src[..]);
        }
        Msg::try_from_bytes(&in_data).map(Some).map_err(|e| {
            // A malformed or adversarial frame: log it and surface an
            // error instead of panicking. Callers (e.g. TcpReceiver)
            // already handle decoder errors by closing the connection.
            log::warn!(
                "Failed to deserialize incoming message ({} bytes): {}",
                in_data.len(),
                e
            );
            io::Error::new(io::ErrorKind::InvalidData, e)
        })
    }
}

#[derive(Debug)]
pub struct EnCodec<I> (pub LengthDelimitedCodec, std::marker::PhantomData<I>);

impl<I> EnCodec<I> {
    pub fn new() -> Self {
        let mut length_codec = LengthDelimitedCodec::new();
        length_codec.set_max_frame_length(400* 1_024 * 1_024 * 1_024);
        EnCodec(length_codec,std::marker::PhantomData::<I>)
    }
}

impl<I> Default for EnCodec<I> {
    fn default() -> Self {
        Self::new()
    }
}

impl<I> std::clone::Clone for EnCodec<I> {
    fn clone(&self) -> Self {
        EnCodec::new()
    }
}

impl<I> Encoder<I> for EnCodec<I> 
where I:Message,
{
    type Error = io::Error;

    fn encode(&mut self, item: I, dst:&mut BytesMut) -> Result<(),Self::Error> {
        let data = I::to_bytes(&item);
        let buf = Bytes::from(data);
        self.0.encode(buf, dst)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The memory of a large frame is free after the decoding, and the small
    /// frame that came with it is still there.
    #[test]
    fn a_large_frame_gives_its_memory_back() {
        let (large, small) = ("x".repeat(4 * LARGE_FRAME), "small".to_string());
        let mut buffer = BytesMut::new();
        let mut encoder = EnCodec::<String>::new();
        encoder.encode(large.clone(), &mut buffer).unwrap();
        encoder.encode(small.clone(), &mut buffer).unwrap();

        let mut decoder = Decodec::<String>::new();
        assert_eq!(decoder.decode(&mut buffer).unwrap(), Some(large));
        assert!(buffer.capacity() < LARGE_FRAME);
        assert_eq!(decoder.decode(&mut buffer).unwrap(), Some(small));
        assert_eq!(decoder.decode(&mut buffer).unwrap(), None);
    }
}
