use crate::{
    Error,
    Table,
    Value,
    runtime::Result,
};

impl Table {
    pub fn required_string_field(&self, key: &str) -> Result<String> {
        match self.get(key)? {
            Value::String(value) => String::from_utf8(value)
                .map_err(|error| Error::Runtime(format!("{key} must be valid UTF-8: {error}"))),
            Value::Nil => Err(Error::Runtime(format!("missing required field: {key}"))),
            other => Err(Error::Runtime(format!(
                "{key} must be a string, got {}",
                other.type_name()
            ))),
        }
    }

    pub fn optional_string_field(&self, key: &str) -> Result<Option<String>> {
        match self.get(key)? {
            Value::Nil => Ok(None),
            Value::String(value) => String::from_utf8(value)
                .map(Some)
                .map_err(|error| Error::Runtime(format!("{key} must be valid UTF-8: {error}"))),
            other => Err(Error::Runtime(format!(
                "{key} must be a string or nil, got {}",
                other.type_name()
            ))),
        }
    }

    pub fn required_bool_field(&self, key: &str) -> Result<bool> {
        match self.get(key)? {
            Value::Boolean(value) => Ok(value),
            Value::Nil => Err(Error::Runtime(format!("missing required field: {key}"))),
            other => Err(Error::Runtime(format!(
                "{key} must be a boolean, got {}",
                other.type_name()
            ))),
        }
    }

    pub fn optional_bool_field(&self, key: &str) -> Result<Option<bool>> {
        match self.get(key)? {
            Value::Nil => Ok(None),
            Value::Boolean(value) => Ok(Some(value)),
            other => Err(Error::Runtime(format!(
                "{key} must be a boolean or nil, got {}",
                other.type_name()
            ))),
        }
    }

    pub fn required_i64_field(&self, key: &str) -> Result<i64> {
        match self.get(key)? {
            Value::Integer(value) => Ok(value),
            Value::Number(value) => number_to_i64(value)
                .ok_or_else(|| Error::Runtime(format!("{key} must be an integer"))),
            Value::Nil => Err(Error::Runtime(format!("missing required field: {key}"))),
            other => Err(Error::Runtime(format!(
                "{key} must be an integer, got {}",
                other.type_name()
            ))),
        }
    }

    pub fn optional_i64_field(&self, key: &str) -> Result<Option<i64>> {
        match self.get(key)? {
            Value::Nil => Ok(None),
            Value::Integer(value) => Ok(Some(value)),
            Value::Number(value) => number_to_i64(value)
                .map(Some)
                .ok_or_else(|| Error::Runtime(format!("{key} must be an integer or nil"))),
            other => Err(Error::Runtime(format!(
                "{key} must be an integer or nil, got {}",
                other.type_name()
            ))),
        }
    }

    pub fn required_table_field(&self, key: &str) -> Result<Table> {
        match self.get(key)? {
            Value::Table(value) => Ok(value),
            Value::Nil => Err(Error::Runtime(format!("missing required field: {key}"))),
            other => Err(Error::Runtime(format!(
                "{key} must be a table, got {}",
                other.type_name()
            ))),
        }
    }

    pub fn optional_table_field(&self, key: &str) -> Result<Option<Table>> {
        match self.get(key)? {
            Value::Nil => Ok(None),
            Value::Table(value) => Ok(Some(value)),
            other => Err(Error::Runtime(format!(
                "{key} must be a table or nil, got {}",
                other.type_name()
            ))),
        }
    }
}

/// `value` as an `i64`, if it is a whole number in its range.
#[expect(
    clippy::cast_possible_truncation,
    reason = "a whole number in `i64`'s range converts exactly"
)]
pub(crate) fn number_to_i64(value: f64) -> Option<i64> {
    if value.is_finite()
        && value.fract() == 0.0
        && value >= i64::MIN as f64
        && value < 9_223_372_036_854_775_808.0
    {
        Some(value as i64)
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Vm;

    #[test]
    #[cfg_attr(miri, ignore = "requires Luau C VM")]
    fn reads_i64_fields_without_lossy_numbers() -> Result<()> {
        let vm = Vm::new()?;
        let table = vm.create_table()?;
        table.set("integer", Value::Integer(7))?;
        table.set("number", Value::Number(8.0))?;
        table.set("fraction", Value::Number(8.5))?;
        table.set("nan", Value::Number(f64::NAN))?;

        assert_eq!(table.required_i64_field("integer")?, 7);
        assert_eq!(table.optional_i64_field("number")?, Some(8));
        assert!(table.optional_i64_field("fraction").is_err());
        assert!(table.optional_i64_field("nan").is_err());
        Ok(())
    }
}
