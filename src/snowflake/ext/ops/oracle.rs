//! k16 fork: render unresolved source values as PG text for destinations
//! that take neutral values (Snowflake), attached to `ops::oracle` as its
//! `snowflake` child module. See FORK.md.

use super::*;

impl Oracle {
    /// Render source values through the shadow's typoutput, as `(type oid,
    /// typmod, cell)` in order. Cells are on-disk bodies, typinput text or
    /// COPY `typsend` bytes; requests split at the bridge's frame cap. The
    /// ClickHouse Native path stays independent
    pub async fn render_text_cells(
        &self,
        db: Oid,
        cells: &[(u32, i32, &OracleCell)],
    ) -> Result<Vec<String>, OracleError> {
        let mut out = Vec::with_capacity(cells.len());
        let mut start = 0;
        while start < cells.len() {
            let mut size = 4usize;
            let mut end = start;
            while end < cells.len() {
                let next = 4 + 4 + cells[end].2.wire_bytes();
                if end > start && size + next + 5 > MAX_REQUEST_BYTES {
                    break;
                }
                size += next;
                end += 1;
            }
            if size + 5 > MAX_REQUEST_BYTES {
                return Err(OracleError::Bridge(BridgeError::RequestTooLarge {
                    len: size + 5,
                    cap: MAX_REQUEST_BYTES,
                }));
            }
            let batch = &cells[start..end];
            let mut frame = request_frame(size);
            frame.extend_from_slice(&(batch.len() as u32).to_be_bytes());
            for (oid, typmod, cell) in batch {
                frame.extend_from_slice(&oid.to_be_bytes());
                frame.extend_from_slice(&typmod.to_be_bytes());
                let (tag, body) = match cell {
                    OracleCell::DiskRaw(b) => (CELL_DISK_RAW, b),
                    OracleCell::TextInput(b) => (CELL_TEXT, b),
                    OracleCell::BinaryInput(b) => (CELL_BINARY, b),
                    OracleCell::Default | OracleCell::Literal(_) => {
                        return Err(OracleError::Response(
                            "render_text received non-source cell".into(),
                        ));
                    }
                };
                frame.push(tag);
                put_lenstr(&mut frame, body);
            }
            let response = self.bridge(db)?.render_text(frame).await?;
            out.extend(decode_text_response(&response, batch.len())?);
            start = end;
        }
        Ok(out)
    }
}

fn decode_text_response(frame: &[u8], expected: usize) -> Result<Vec<String>, OracleError> {
    let bad = |s: &str| OracleError::Response(s.into());
    if frame.len() < 5 || frame[0] != 0 {
        return Err(bad("render_text response missing success header"));
    }
    let n = u32::from_be_bytes(frame[1..5].try_into().unwrap()) as usize;
    if n != expected {
        return Err(OracleError::Response(format!(
            "render_text returned {n} cells, expected {expected}"
        )));
    }
    let mut pos = 5;
    let mut out = Vec::with_capacity(n);
    for _ in 0..n {
        if frame.len() - pos < 4 {
            return Err(bad("short render_text length"));
        }
        let len = u32::from_be_bytes(frame[pos..pos + 4].try_into().unwrap()) as usize;
        pos += 4;
        if len > frame.len() - pos {
            return Err(bad("short render_text value"));
        }
        out.push(
            std::str::from_utf8(&frame[pos..pos + len])
                .map_err(|_| bad("render_text returned non-UTF-8"))?
                .to_owned(),
        );
        pos += len;
    }
    if pos != frame.len() {
        return Err(bad("trailing render_text bytes"));
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn neutral_text_response_rejects_bad_frames() {
        let mut ok = vec![0];
        ok.extend_from_slice(&1u32.to_be_bytes());
        ok.extend_from_slice(&3u32.to_be_bytes());
        ok.extend_from_slice(b"abc");
        assert_eq!(decode_text_response(&ok, 1).unwrap(), vec!["abc"]);
        assert!(decode_text_response(&ok, 2).is_err());
        let mut bad = ok.clone();
        bad.push(0);
        assert!(decode_text_response(&bad, 1).is_err());
        ok[9] = 0xff;
        assert!(decode_text_response(&ok, 1).is_err());
    }
}
