// Licensed to the Apache Software Foundation (ASF) under one or more
// contributor license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright ownership.
// The ASF licenses this file to You under the Apache License, Version 2.0
// (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
// Modified for Koral from flink-core core/memory/{DataOutputSerializer,
// DataInputDeserializer}.java, types/StringValue.java and util/StringUtils.java
// at c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink's in-memory `DataOutput` / `DataInput` byte layout: big-endian primitives,
//! `writeUTF` (modified UTF-8 with a two byte length), `StringValue` strings and the
//! nullable-string helpers built on them.
//!
//! Java strings are sequences of UTF-16 code units; Rust strings are not allowed to
//! hold an unpaired surrogate, so reading one fails with `InvalidData` where Java
//! would return it.

use std::io;

const HIGH_BIT: u32 = 0x80;

fn eof() -> io::Error {
    io::Error::new(io::ErrorKind::UnexpectedEof, "EOFException")
}

fn invalid(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message.to_owned())
}

/// Flink `DataOutputSerializer`: an growing in-memory byte buffer.
#[derive(Debug, Default, Clone)]
pub struct DataOutputSerializer {
    buffer: Vec<u8>,
}

impl DataOutputSerializer {
    /// Creates an empty serializer.
    pub fn new() -> Self {
        Self::default()
    }

    /// The bytes written so far.
    pub fn as_slice(&self) -> &[u8] {
        &self.buffer
    }

    /// The bytes written so far, as an owned vector.
    pub fn into_vec(self) -> Vec<u8> {
        self.buffer
    }

    /// The number of bytes written.
    pub fn length(&self) -> usize {
        self.buffer.len()
    }

    /// Empties the buffer.
    pub fn clear(&mut self) {
        self.buffer.clear();
    }

    /// `write(byte[])`.
    pub fn write(&mut self, bytes: &[u8]) {
        self.buffer.extend_from_slice(bytes);
    }

    /// `writeBoolean`.
    pub fn write_boolean(&mut self, value: bool) {
        self.buffer.push(u8::from(value));
    }

    /// `writeByte`.
    pub fn write_byte(&mut self, value: u8) {
        self.buffer.push(value);
    }

    /// `writeShort`.
    pub fn write_short(&mut self, value: i16) {
        self.buffer.extend_from_slice(&value.to_be_bytes());
    }

    /// `writeInt`.
    pub fn write_int(&mut self, value: i32) {
        self.buffer.extend_from_slice(&value.to_be_bytes());
    }

    /// `writeLong`.
    pub fn write_long(&mut self, value: i64) {
        self.buffer.extend_from_slice(&value.to_be_bytes());
    }

    /// `writeUTF`: modified UTF-8 behind an unsigned 16-bit length. Fails with
    /// `InvalidData` when the encoding exceeds 65535 bytes, like Java's
    /// `UTFDataFormatException`.
    pub fn write_utf(&mut self, value: &str) -> io::Result<()> {
        let mut encoded = Vec::with_capacity(value.len());
        for unit in value.encode_utf16() {
            if (0x0001..=0x007F).contains(&unit) {
                encoded.push(unit as u8);
            } else if unit > 0x07FF {
                encoded.push(0xE0 | ((unit >> 12) & 0x0F) as u8);
                encoded.push(0x80 | ((unit >> 6) & 0x3F) as u8);
                encoded.push(0x80 | (unit & 0x3F) as u8);
            } else {
                encoded.push(0xC0 | ((unit >> 6) & 0x1F) as u8);
                encoded.push(0x80 | (unit & 0x3F) as u8);
            }
        }
        let length = u16::try_from(encoded.len()).map_err(|_| {
            invalid(&format!(
                "UTFDataFormatException: Encoded string is too long: {}",
                encoded.len()
            ))
        })?;
        self.buffer.extend_from_slice(&length.to_be_bytes());
        self.buffer.extend_from_slice(&encoded);
        Ok(())
    }

    /// `StringValue.writeString`: the length plus one as a variable-length integer,
    /// then every UTF-16 code unit as a variable-length integer.
    pub fn write_string(&mut self, value: &str) {
        let units: Vec<u16> = value.encode_utf16().collect();
        self.write_varint(units.len() as u32 + 1);
        for unit in units {
            self.write_varint(u32::from(unit));
        }
    }

    /// `StringUtils.writeNullableString`.
    pub fn write_nullable_string(&mut self, value: Option<&str>) {
        match value {
            Some(value) => {
                self.write_boolean(true);
                self.write_string(value);
            }
            None => self.write_boolean(false),
        }
    }

    fn write_varint(&mut self, mut value: u32) {
        while value >= HIGH_BIT {
            self.buffer.push((value | HIGH_BIT) as u8);
            value >>= 7;
        }
        self.buffer.push(value as u8);
    }
}

/// Flink `DataInputDeserializer`: reads the layout [`DataOutputSerializer`] writes.
#[derive(Debug, Clone)]
pub struct DataInputDeserializer<'a> {
    buffer: &'a [u8],
    position: usize,
}

impl<'a> DataInputDeserializer<'a> {
    /// Reads from the start of `buffer`.
    pub fn new(buffer: &'a [u8]) -> Self {
        Self {
            buffer,
            position: 0,
        }
    }

    /// The number of unread bytes.
    pub fn available(&self) -> usize {
        self.buffer.len() - self.position
    }

    fn take(&mut self, count: usize) -> io::Result<&'a [u8]> {
        if self.available() < count {
            return Err(eof());
        }
        let bytes = &self.buffer[self.position..self.position + count];
        self.position += count;
        Ok(bytes)
    }

    /// `readFully(byte[] , 0, count)`.
    pub fn read_fully(&mut self, count: usize) -> io::Result<Vec<u8>> {
        self.take(count).map(<[u8]>::to_vec)
    }

    /// `readBoolean`.
    pub fn read_boolean(&mut self) -> io::Result<bool> {
        Ok(self.take(1)?[0] != 0)
    }

    /// `readByte`.
    pub fn read_byte(&mut self) -> io::Result<i8> {
        Ok(self.take(1)?[0] as i8)
    }

    /// `readUnsignedByte`.
    pub fn read_unsigned_byte(&mut self) -> io::Result<u8> {
        Ok(self.take(1)?[0])
    }

    /// `readUnsignedShort`.
    pub fn read_unsigned_short(&mut self) -> io::Result<u16> {
        let bytes = self.take(2)?;
        Ok(u16::from_be_bytes([bytes[0], bytes[1]]))
    }

    /// `readShort`.
    pub fn read_short(&mut self) -> io::Result<i16> {
        self.read_unsigned_short().map(|value| value as i16)
    }

    /// `readInt`.
    pub fn read_int(&mut self) -> io::Result<i32> {
        let bytes = self.take(4)?;
        Ok(i32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]))
    }

    /// `readLong`.
    pub fn read_long(&mut self) -> io::Result<i64> {
        let bytes = self.take(8)?;
        let mut array = [0_u8; 8];
        array.copy_from_slice(bytes);
        Ok(i64::from_be_bytes(array))
    }

    /// `readUTF`, including `DataInputStream`'s malformed-input checks.
    pub fn read_utf(&mut self) -> io::Result<String> {
        let length = usize::from(self.read_unsigned_short()?);
        let bytes = self.take(length)?;
        let mut units: Vec<u16> = Vec::with_capacity(length);
        let mut i = 0;
        while i < length {
            let a = u16::from(bytes[i]);
            match a >> 4 {
                0..=7 => {
                    units.push(a);
                    i += 1;
                }
                12 | 13 => {
                    if i + 2 > length {
                        return Err(invalid(
                            "UTFDataFormatException: malformed input: partial character at end",
                        ));
                    }
                    let b = u16::from(bytes[i + 1]);
                    if b & 0xC0 != 0x80 {
                        return Err(invalid(&format!(
                            "UTFDataFormatException: malformed input around byte {}",
                            i + 2
                        )));
                    }
                    units.push(((a & 0x1F) << 6) | (b & 0x3F));
                    i += 2;
                }
                14 => {
                    if i + 3 > length {
                        return Err(invalid(
                            "UTFDataFormatException: malformed input: partial character at end",
                        ));
                    }
                    let b = u16::from(bytes[i + 1]);
                    let c = u16::from(bytes[i + 2]);
                    if b & 0xC0 != 0x80 || c & 0xC0 != 0x80 {
                        return Err(invalid(&format!(
                            "UTFDataFormatException: malformed input around byte {}",
                            i + 2
                        )));
                    }
                    units.push(((a & 0x0F) << 12) | ((b & 0x3F) << 6) | (c & 0x3F));
                    i += 3;
                }
                _ => {
                    return Err(invalid(&format!(
                        "UTFDataFormatException: malformed input around byte {i}"
                    )));
                }
            }
        }
        String::from_utf16(&units).map_err(|_| invalid("unpaired surrogate in a UTF-16 string"))
    }

    /// `StringValue.readString` for a string that is not null.
    pub fn read_string(&mut self) -> io::Result<String> {
        // A first byte of zero is the null string.
        if self.buffer.get(self.position) == Some(&0) {
            self.position += 1;
            return Err(invalid("a null string where a string is required"));
        }
        // Java keeps the length, less one, in an `int`: a non-canonical zero or a length of
        // 2^31 and more is negative there and `new String(data, 0, len)` throws.
        let length = (self.read_varint()? as i32).wrapping_sub(1);
        if length < 0 {
            return Err(invalid(
                "StringIndexOutOfBoundsException: the length of the string is negative",
            ));
        }
        let length = length as usize;
        if length > self.available() {
            return Err(eof());
        }
        let mut units = Vec::with_capacity(length);
        for _ in 0..length {
            units.push(self.read_varint()? as u16);
        }
        String::from_utf16(&units).map_err(|_| invalid("unpaired surrogate in a UTF-16 string"))
    }

    /// `StringUtils.readNullableString`.
    pub fn read_nullable_string(&mut self) -> io::Result<Option<String>> {
        if self.read_boolean()? {
            self.read_string().map(Some)
        } else {
            Ok(None)
        }
    }

    fn read_varint(&mut self) -> io::Result<u32> {
        let mut value = u32::from(self.read_unsigned_byte()?);
        if value >= HIGH_BIT {
            let mut shift = 7;
            value &= 0x7F;
            loop {
                let current = u32::from(self.read_unsigned_byte()?);
                if current < HIGH_BIT {
                    // Java shifts an int by the distance modulo 32.
                    value |= current.wrapping_shl(shift);
                    break;
                }
                value |= (current & 0x7F).wrapping_shl(shift);
                shift = shift.wrapping_add(7);
            }
        }
        Ok(value)
    }
}
