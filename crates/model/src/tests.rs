use crate::{Board, Pixel};

#[test]
fn coordinates_cannot_alias_another_row_or_missing_pixel() {
    let board = Board {
        width: 2,
        height: 2,
        rgb: vec![[0; 3], [1; 3], [2; 3]],
        heat: None,
    };
    let target = Pixel {
        x: 0,
        y: 1,
        rgb: [2; 3],
    };
    assert!(board.matches(target), "second row must start at offset two");
    assert_eq!(board.index(2, 0), None, "column crossed a row boundary");
    assert_eq!(board.index(1, 1), None, "truncated RGB buffer");
    assert!(!board.matches(Pixel { x: 1, ..target }), "absent color");
}

#[test]
fn oversized_stride_cannot_wrap_to_the_first_pixel() {
    let board = Board {
        width: u32::MAX,
        height: 3,
        rgb: vec![[0; 3]],
        heat: None,
    };
    assert_eq!(board.index(1, 1), None, "row offset plus column wrapped");
    assert_eq!(board.index(2, 2), None, "stride multiplication wrapped");
}
