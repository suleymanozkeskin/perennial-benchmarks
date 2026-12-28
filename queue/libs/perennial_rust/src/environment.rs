//! The settings that the harness gives in environment variables.

use std::str::FromStr;

/// The text of a variable that must be set. The error names the variable.
pub fn required(name: &str) -> Result<String, String> {
    optional(name).ok_or_else(|| format!("{name} is not set"))
}

/// The text of a variable; `None` when it is not set or empty.
pub fn optional(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|text| !text.is_empty())
}

/// `text` as a number. The error names the variable `name`.
pub fn number_in<N: FromStr>(name: &str, text: &str) -> Result<N, String> {
    text.parse().map_err(|_no_number| format!("{name}={text:?} is no whole number in its range"))
}

pub fn required_number<N: FromStr>(name: &str) -> Result<N, String> {
    number_in(name, &required(name)?)
}
