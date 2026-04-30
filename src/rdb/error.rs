use thiserror::Error;

#[derive(Debug, Error)]
pub enum RdbError {
    #[error("invalid RDB magic string")]
    InvalidMagic,
    #[error("unexpected end of file")]
    UnexpectedEof,
    #[error("invalid length encoding byte: 0x{0:02X}")]
    InvalidEncoding(u8),
    #[error("unsupported value type: 0x{0:02X}")]
    UnsupportedValueType(u8),
    #[error(transparent)]
    Io(#[from] std::io::Error),
}
