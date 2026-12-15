pub(crate) fn numeric_parts(weight: i32, digits: &[i16]) -> Option<(i16, &[i16])> {
    let Some(lead) = digits.iter().position(|&d| d != 0) else {
        return Some((0, &[]));
    };
    let weight = weight.checked_sub(i32::try_from(lead).ok()?)?;
    Some((i16::try_from(weight).ok()?, &digits[lead..]))
}
