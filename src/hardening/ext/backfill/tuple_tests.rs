#[test]
fn numeric_rejects_unrepresentable_weight() {
    use crate::decode::codecs::{numeric_from_text, render_numeric_text};
    let largest = format!("1{}", "0".repeat(131_071));
    let body = numeric_from_text(&largest).unwrap();
    assert_eq!(&body[2..4], &i16::MAX.to_le_bytes());
    let mut rendered = String::new();
    render_numeric_text(&body, &mut rendered).unwrap();
    assert_eq!(rendered, largest);
    assert_eq!(numeric_from_text(&format!("0000{largest}")).unwrap(), body);
    assert_eq!(numeric_from_text("-0000"), numeric_from_text("0"));
    assert!(numeric_from_text(&format!("1{largest}")).is_none());
}

#[test]
fn numeric_rejects_underflow_after_trimming() {
    let raw: Vec<u8> = [2, i16::MIN, 0, 0, 0, 1]
        .into_iter()
        .flat_map(i16::to_be_bytes)
        .collect();
    assert!(numeric_from_send(&raw).unwrap_err().contains("weight"));
}
