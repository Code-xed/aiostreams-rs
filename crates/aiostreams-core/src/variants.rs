use regex::RegexBuilder;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

#[derive(Debug, Clone, Default)]
pub struct VariantEvalContext {
    pub resource: String,
    pub media_type: Option<String>,
    pub id: Option<String>,
    pub user_agent: String,
    pub query: HashMap<String, String>,
    pub headers: HashMap<String, String>,
    pub health: HashMap<String, bool>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct VariantOutcome {
    pub id: String,
    pub when: String,
    pub matched: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// Evaluates a conditional activation expression such as:
/// `userAgent contains "Stremio" and (resource == "stream" or health.rd)`
pub fn evaluate_condition(expr: &str, ctx: &VariantEvalContext) -> Result<bool, String> {
    let trimmed = expr.trim();
    if trimmed.is_empty() || trimmed.eq_ignore_ascii_case("true") {
        return Ok(true);
    }
    if trimmed.eq_ignore_ascii_case("false") {
        return Ok(false);
    }
    let tokens = tokenize(trimmed)?;
    let mut parser = ExprParser {
        tokens: &tokens,
        pos: 0,
        ctx,
    };
    let val = parser.parse_or()?;
    if parser.pos < parser.tokens.len() {
        return Err(format!(
            "Unexpected token near '{}'",
            parser.tokens[parser.pos]
        ));
    }
    Ok(val)
}

fn tokenize(input: &str) -> Result<Vec<String>, String> {
    let mut tokens = Vec::new();
    let chars: Vec<char> = input.chars().collect();
    let mut i = 0;
    while i < chars.len() {
        let ch = chars[i];
        if ch.is_whitespace() {
            i += 1;
            continue;
        }
        if matches!(ch, '(' | ')') {
            tokens.push(ch.to_string());
            i += 1;
            continue;
        }
        if i + 1 < chars.len() {
            let two: String = [ch, chars[i + 1]].iter().collect();
            if matches!(two.as_str(), "&&" | "||" | "==" | "!=" | "~=") {
                tokens.push(two);
                i += 2;
                continue;
            }
        }
        if ch == '!' {
            tokens.push("!".to_string());
            i += 1;
            continue;
        }
        if ch == '"' || ch == '\'' {
            let quote = ch;
            i += 1;
            let mut s = String::from(quote);
            while i < chars.len() && chars[i] != quote {
                if chars[i] == '\\' && i + 1 < chars.len() {
                    i += 1;
                }
                s.push(chars[i]);
                i += 1;
            }
            if i >= chars.len() {
                return Err("Unterminated string literal".to_string());
            }
            s.push(quote);
            i += 1;
            tokens.push(s);
            continue;
        }
        let mut word = String::new();
        while i < chars.len()
            && !chars[i].is_whitespace()
            && !matches!(chars[i], '(' | ')' | '!' | '=' | '&' | '|' | '~')
        {
            word.push(chars[i]);
            i += 1;
        }
        if word.is_empty() {
            return Err(format!("Unexpected character '{}'", chars[i]));
        }
        tokens.push(word);
    }
    Ok(tokens)
}

struct ExprParser<'a> {
    tokens: &'a [String],
    pos: usize,
    ctx: &'a VariantEvalContext,
}

impl<'a> ExprParser<'a> {
    fn peek(&self) -> Option<&str> {
        self.tokens.get(self.pos).map(String::as_str)
    }

    fn next(&mut self) -> Option<&str> {
        let t = self.tokens.get(self.pos).map(String::as_str);
        if t.is_some() {
            self.pos += 1;
        }
        t
    }

    fn parse_or(&mut self) -> Result<bool, String> {
        let mut left = self.parse_and()?;
        while matches!(self.peek(), Some(t) if t == "||" || t.eq_ignore_ascii_case("or")) {
            self.next();
            let right = self.parse_and()?;
            left = left || right;
        }
        Ok(left)
    }

    fn parse_and(&mut self) -> Result<bool, String> {
        let mut left = self.parse_unary()?;
        while matches!(self.peek(), Some(t) if t == "&&" || t.eq_ignore_ascii_case("and")) {
            self.next();
            let right = self.parse_unary()?;
            left = left && right;
        }
        Ok(left)
    }

    fn parse_unary(&mut self) -> Result<bool, String> {
        if matches!(self.peek(), Some(t) if t == "!" || t.eq_ignore_ascii_case("not")) {
            self.next();
            return Ok(!self.parse_unary()?);
        }
        self.parse_primary()
    }

    fn parse_primary(&mut self) -> Result<bool, String> {
        if self.peek() == Some("(") {
            self.next();
            let v = self.parse_or()?;
            if self.next() != Some(")") {
                return Err("Expected closing ')'".to_string());
            }
            return Ok(v);
        }

        let Some(lhs_tok) = self.next().map(str::to_string) else {
            return Err("Unexpected end of expression".to_string());
        };

        if let Some(op) = self.peek().map(str::to_string) {
            if matches!(
                op.to_ascii_lowercase().as_str(),
                "==" | "!=" | "contains" | "startswith" | "endswith" | "matches" | "~="
            ) {
                self.next();
                let Some(rhs_tok) = self.next().map(str::to_string) else {
                    return Err(format!("Missing right-hand operand after '{op}'"));
                };
                let lhs = self.resolve_value(&lhs_tok);
                let rhs = unquote(&rhs_tok);
                return match op.to_ascii_lowercase().as_str() {
                    "==" => Ok(lhs.eq_ignore_ascii_case(&rhs)),
                    "!=" => Ok(!lhs.eq_ignore_ascii_case(&rhs)),
                    "contains" => Ok(lhs.to_ascii_lowercase().contains(&rhs.to_ascii_lowercase())),
                    "startswith" => Ok(lhs
                        .to_ascii_lowercase()
                        .starts_with(&rhs.to_ascii_lowercase())),
                    "endswith" => Ok(lhs
                        .to_ascii_lowercase()
                        .ends_with(&rhs.to_ascii_lowercase())),
                    "matches" | "~=" => {
                        let rx = RegexBuilder::new(&rhs)
                            .case_insensitive(true)
                            .size_limit(1 << 20)
                            .build()
                            .map_err(|e| format!("Invalid regex: {e}"))?;
                        Ok(rx.is_match(&lhs))
                    }
                    _ => unreachable!(),
                };
            }
        }

        if lhs_tok.eq_ignore_ascii_case("true") {
            return Ok(true);
        }
        if lhs_tok.eq_ignore_ascii_case("false") {
            return Ok(false);
        }
        if let Some(hid) = lhs_tok.strip_prefix("health.") {
            return Ok(self.ctx.health.get(hid).copied().unwrap_or(false));
        }
        Ok(!self.resolve_value(&lhs_tok).is_empty())
    }

    fn resolve_value(&self, key: &str) -> String {
        if (key.starts_with('"') && key.ends_with('"'))
            || (key.starts_with('\'') && key.ends_with('\''))
        {
            return unquote(key);
        }
        match key {
            "resource" => self.ctx.resource.clone(),
            "type" => self.ctx.media_type.clone().unwrap_or_default(),
            "id" => self.ctx.id.clone().unwrap_or_default(),
            "userAgent" | "ua" => self.ctx.user_agent.clone(),
            other => {
                if let Some(qk) = other.strip_prefix("query.") {
                    return self.ctx.query.get(qk).cloned().unwrap_or_default();
                }
                if let Some(hk) = other.strip_prefix("headers.") {
                    let hk_lower = hk.to_ascii_lowercase();
                    return self
                        .ctx
                        .headers
                        .iter()
                        .find(|(k, _)| k.eq_ignore_ascii_case(&hk_lower))
                        .map(|(_, v)| v.clone())
                        .unwrap_or_default();
                }
                if let Some(hid) = other.strip_prefix("health.") {
                    return self
                        .ctx
                        .health
                        .get(hid)
                        .copied()
                        .unwrap_or(false)
                        .to_string();
                }
                other.to_string()
            }
        }
    }
}

fn unquote(s: &str) -> String {
    if s.len() >= 2
        && ((s.starts_with('"') && s.ends_with('"'))
            || (s.starts_with('\'') && s.ends_with('\'')))
    {
        s[1..s.len() - 1].to_string()
    } else {
        s.to_string()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn evaluates_variant_conditions() {
        let mut ctx = VariantEvalContext {
            resource: "stream".into(),
            media_type: Some("movie".into()),
            id: Some("tt1375666".into()),
            user_agent: "Stremio/4.4".into(),
            ..Default::default()
        };
        ctx.health.insert("rd".into(), true);
        assert!(
            evaluate_condition(
                r#"userAgent contains "stremio" and (resource == "stream" and health.rd)"#,
                &ctx
            )
            .unwrap()
        );
        assert!(!evaluate_condition(r#"not health.rd or type == "series""#, &ctx).unwrap());
    }
}
