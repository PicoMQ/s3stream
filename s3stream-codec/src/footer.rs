use bytes::{BufMut, BytesMut};

use crate::error::CodecError;

pub const FOOTER_SIZE: usize = 48;
pub const FOOTER_MAGIC: u64 = 0x88E2_41B7_85F4_CFF7;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Footer {
    pub index_position: u64,
    pub index_size: u32,
}

impl Footer {
    pub fn new(index_position: u64, index_size: usize) -> Result<Self, CodecError> {
        let index_size =
            u32::try_from(index_size).map_err(|_| CodecError::IndexTooLarge { len: index_size })?;

        Ok(Self {
            index_position,
            index_size,
        })
    }

    pub fn encode(&self, buf: &mut BytesMut) {
        buf.put_u64(self.index_position);
        buf.put_u32(self.index_size);
        buf.put_bytes(0, 40 - 8 - 4);
        buf.put_u64(FOOTER_MAGIC);
    }

    pub fn decode(buf: &[u8]) -> Result<Self, CodecError> {
        if buf.len() != FOOTER_SIZE {
            return Err(CodecError::FooterLength { len: buf.len() });
        }
        let magic = u64::from_be_bytes(buf[40..48].try_into().unwrap());
        if magic != FOOTER_MAGIC {
            return Err(CodecError::FooterMagic { actual: magic });
        }
        Ok(Self {
            index_position: u64::from_be_bytes(buf[0..8].try_into().unwrap()),
            index_size: u32::from_be_bytes(buf[8..12].try_into().unwrap()),
        })
    }
}
