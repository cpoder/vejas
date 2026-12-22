use super::LANGUAGE_VJS;

/// The book's language reference is the text `vejas_language` serves every
/// agent, word for word: a rule added to one only is a rule half the
/// readers never see.
#[test]
fn the_book_shows_the_language_agents_read() {
    let book = include_str!("../../../docs/book/src/reference/vejascript.md");
    let shown = book.split("```text\n").nth(1).and_then(|b| b.split("```").next());
    assert_eq!(
        shown.map(str::trim_end),
        Some(LANGUAGE_VJS.trim_end()),
        "docs/book/src/reference/vejascript.md and LANGUAGE_VJS differ"
    );
}
