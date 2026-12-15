use super::*;

impl PlanWriter {
    pub(super) fn wire_count(field: &str, value: usize) -> Result<u32> {
        u32::try_from(value).map_err(|_| PlanSpoolError::Format {
            detail: format!("{field} {value} exceeds the u32 limit"),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn spool_frame_length_fits_wire() {
        let max = u32::MAX as usize;
        assert_eq!(
            PlanWriter::wire_count("frame length", max).unwrap(),
            u32::MAX
        );
        let error = PlanWriter::wire_count("frame length", max + 1).unwrap_err();
        assert!(error.to_string().contains("frame length"), "{error}");
    }
}
