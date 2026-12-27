use std::collections::{HashMap, HashSet};

use crate::error::{ApiError, ErrorCode};
use crate::models::{ParsedStream, StreamContext};

#[derive(Debug, Clone, PartialEq)]
pub enum SelValue {
    Null,
    Bool(bool),
    Number(f64),
    Str(String),
    Streams(Vec<ParsedStream>),
    List(Vec<SelValue>),
}

impl SelValue {
    pub fn is_truthy(&self) -> bool {
        match self {
            Self::Null => false,
            Self::Bool(b) => *b,
            Self::Number(n) => *n != 0.0 && !n.is_nan(),
            Self::Str(s) => !s.is_empty(),
            Self::Streams(v) => !v.is_empty(),
            Self::List(v) => !v.is_empty(),
        }
    }

    pub fn as_f64(&self) -> f64 {
        match self {
            Self::Number(n) => *n,
            Self::Bool(b) => {
                if *b {
                    1.0
                } else {
                    0.0
                }
            }
            Self::Str(s) => s.parse::<f64>().unwrap_or(0.0),
            Self::Streams(v) => v.len() as f64,
            Self::List(v) => v.len() as f64,
            Self::Null => 0.0,
        }
    }

    pub fn as_string(&self) -> String {
        match self {
            Self::Null => String::new(),
            Self::Bool(b) => b.to_string(),
            Self::Number(n) => {
                if n.fract() == 0.0 {
                    format!("{}", *n as i64)
                } else {
                    n.to_string()
                }
            }
            Self::Str(s) => s.clone(),
            Self::Streams(v) => format!("[{} streams]", v.len()),
            Self::List(v) => v
                .iter()
                .map(|x| x.as_string())
                .collect::<Vec<_>>()
                .join(", "),
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
enum Token {
    Number(f64),
    Str(String),
    Ident(String),
    Bool(bool),
    LParen,
    RParen,
    LBracket,
    RBracket,
    Comma,
    Question,
    Colon,
    Plus,
    Minus,
    Star,
    Slash,
    Bang,
    EqEq,
    NotEq,
    Lt,
    Le,
    Gt,
    Ge,
    Tilde,
    And,
    Or,
    In,
    Eof,
}

fn tokenize(input: &str) -> Result<Vec<Token>, ApiError> {
    let chars: Vec<char> = input.chars().collect();
    let mut i = 0;
    let mut tokens = Vec::new();

    while i < chars.len() {
        let c = chars[i];
        if c.is_whitespace() {
            i += 1;
            continue;
        }
        match c {
            '(' => {
                tokens.push(Token::LParen);
                i += 1;
            }
            ')' => {
                tokens.push(Token::RParen);
                i += 1;
            }
            '[' => {
                tokens.push(Token::LBracket);
                i += 1;
            }
            ']' => {
                tokens.push(Token::RBracket);
                i += 1;
            }
            ',' => {
                tokens.push(Token::Comma);
                i += 1;
            }
            '?' => {
                tokens.push(Token::Question);
                i += 1;
            }
            ':' => {
                tokens.push(Token::Colon);
                i += 1;
            }
            '+' => {
                tokens.push(Token::Plus);
                i += 1;
            }
            '-' => {
                tokens.push(Token::Minus);
                i += 1;
            }
            '*' => {
                tokens.push(Token::Star);
                i += 1;
            }
            '/' => {
                tokens.push(Token::Slash);
                i += 1;
            }
            '~' => {
                tokens.push(Token::Tilde);
                i += 1;
            }
            '!' => {
                if i + 1 < chars.len() && chars[i + 1] == '=' {
                    tokens.push(Token::NotEq);
                    i += 2;
                } else {
                    tokens.push(Token::Bang);
                    i += 1;
                }
            }
            '=' => {
                if i + 1 < chars.len() && chars[i + 1] == '=' {
                    tokens.push(Token::EqEq);
                    i += 2;
                } else {
                    tokens.push(Token::EqEq);
                    i += 1;
                }
            }
            '<' => {
                if i + 1 < chars.len() && chars[i + 1] == '=' {
                    tokens.push(Token::Le);
                    i += 2;
                } else {
                    tokens.push(Token::Lt);
                    i += 1;
                }
            }
            '>' => {
                if i + 1 < chars.len() && chars[i + 1] == '=' {
                    tokens.push(Token::Ge);
                    i += 2;
                } else {
                    tokens.push(Token::Gt);
                    i += 1;
                }
            }
            '&' if i + 1 < chars.len() && chars[i + 1] == '&' => {
                tokens.push(Token::And);
                i += 2;
            }
            '|' if i + 1 < chars.len() && chars[i + 1] == '|' => {
                tokens.push(Token::Or);
                i += 2;
            }
            '\'' | '"' => {
                let quote = c;
                i += 1;
                let mut s = String::new();
                while i < chars.len() && chars[i] != quote {
                    if chars[i] == '\\' && i + 1 < chars.len() {
                        i += 1;
                        s.push(chars[i]);
                    } else {
                        s.push(chars[i]);
                    }
                    i += 1;
                }
                if i >= chars.len() {
                    return Err(ApiError::with_message(
                        ErrorCode::BadRequest,
                        "Unterminated string literal in stream expression",
                    ));
                }
                i += 1;
                tokens.push(Token::Str(s));
            }
            d if d.is_ascii_digit() => {
                let start = i;
                while i < chars.len() && (chars[i].is_ascii_digit() || chars[i] == '.') {
                    i += 1;
                }
                let num_str: String = chars[start..i].iter().collect();
                let mut num: f64 = num_str.parse().map_err(|_| {
                    ApiError::with_message(
                        ErrorCode::BadRequest,
                        format!("Invalid number literal: {num_str}"),
                    )
                })?;

                // Optional size/duration/bitrate suffix directly attached (e.g. 10GB, 500MB, 24h)
                let u_start = i;
                while i < chars.len() && chars[i].is_ascii_alphabetic() {
                    i += 1;
                }
                if i > u_start {
                    let unit: String = chars[u_start..i].iter().collect::<String>().to_lowercase();
                    let factor = match unit.as_str() {
                        "kb" | "kib" => 1024.0,
                        "mb" | "mib" => 1024.0 * 1024.0,
                        "gb" | "gib" => 1024.0 * 1024.0 * 1024.0,
                        "tb" | "tib" => 1024.0 * 1024.0 * 1024.0 * 1024.0,
                        "kbps" => 1000.0,
                        "mbps" => 1_000_000.0,
                        "gbps" => 1_000_000_000.0,
                        "h" | "hr" => 1.0,
                        "d" => 24.0,
                        "w" => 24.0 * 7.0,
                        _ => 1.0,
                    };
                    num *= factor;
                }
                tokens.push(Token::Number(num));
            }
            a if a.is_ascii_alphabetic() || a == '_' => {
                let start = i;
                while i < chars.len()
                    && (chars[i].is_ascii_alphanumeric() || chars[i] == '_' || chars[i] == '.')
                {
                    i += 1;
                }
                let word: String = chars[start..i].iter().collect();
                match word.as_str() {
                    "true" => tokens.push(Token::Bool(true)),
                    "false" => tokens.push(Token::Bool(false)),
                    "and" | "AND" => tokens.push(Token::And),
                    "or" | "OR" => tokens.push(Token::Or),
                    "not" | "NOT" => tokens.push(Token::Bang),
                    "in" | "IN" => tokens.push(Token::In),
                    _ => tokens.push(Token::Ident(word)),
                }
            }
            other => {
                return Err(ApiError::with_message(
                    ErrorCode::BadRequest,
                    format!("Unexpected token '{other}' in stream expression"),
                ));
            }
        }
    }
    tokens.push(Token::Eof);
    Ok(tokens)
}

#[derive(Debug, Clone)]
enum Expr {
    Bool(bool),
    Number(f64),
    Str(String),
    Ident(String),
    Array(Vec<Expr>),
    Not(Box<Expr>),
    Neg(Box<Expr>),
    Binary {
        op: BinOp,
        left: Box<Expr>,
        right: Box<Expr>,
    },
    Ternary {
        cond: Box<Expr>,
        then_expr: Box<Expr>,
        else_expr: Box<Expr>,
    },
    Call {
        name: String,
        args: Vec<Expr>,
    },
}

#[derive(Debug, Clone, Copy)]
enum BinOp {
    Add,
    Sub,
    Mul,
    Div,
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
    Contains,
    In,
    And,
    Or,
}

struct Parser {
    tokens: Vec<Token>,
    pos: usize,
}

impl Parser {
    fn new(tokens: Vec<Token>) -> Self {
        Self { tokens, pos: 0 }
    }

    fn peek(&self) -> &Token {
        self.tokens.get(self.pos).unwrap_or(&Token::Eof)
    }

    fn next(&mut self) -> Token {
        let t = self.peek().clone();
        if self.pos < self.tokens.len() {
            self.pos += 1;
        }
        t
    }

    fn parse_expr(&mut self) -> Result<Expr, ApiError> {
        self.parse_ternary()
    }

    fn parse_ternary(&mut self) -> Result<Expr, ApiError> {
        let cond = self.parse_or()?;
        if matches!(self.peek(), Token::Question) {
            self.next();
            let then_expr = self.parse_expr()?;
            if !matches!(self.peek(), Token::Colon) {
                return Err(ApiError::with_message(
                    ErrorCode::BadRequest,
                    "Expected ':' in ternary expression",
                ));
            }
            self.next();
            let else_expr = self.parse_expr()?;
            return Ok(Expr::Ternary {
                cond: Box::new(cond),
                then_expr: Box::new(then_expr),
                else_expr: Box::new(else_expr),
            });
        }
        Ok(cond)
    }

    fn parse_or(&mut self) -> Result<Expr, ApiError> {
        let mut left = self.parse_and()?;
        while matches!(self.peek(), Token::Or) {
            self.next();
            let right = self.parse_and()?;
            left = Expr::Binary {
                op: BinOp::Or,
                left: Box::new(left),
                right: Box::new(right),
            };
        }
        Ok(left)
    }

    fn parse_and(&mut self) -> Result<Expr, ApiError> {
        let mut left = self.parse_cmp()?;
        while matches!(self.peek(), Token::And) {
            self.next();
            let right = self.parse_cmp()?;
            left = Expr::Binary {
                op: BinOp::And,
                left: Box::new(left),
                right: Box::new(right),
            };
        }
        Ok(left)
    }

    fn parse_cmp(&mut self) -> Result<Expr, ApiError> {
        let mut left = self.parse_add()?;
        loop {
            let op = match self.peek() {
                Token::EqEq => BinOp::Eq,
                Token::NotEq => BinOp::Ne,
                Token::Lt => BinOp::Lt,
                Token::Le => BinOp::Le,
                Token::Gt => BinOp::Gt,
                Token::Ge => BinOp::Ge,
                Token::Tilde => BinOp::Contains,
                Token::In => BinOp::In,
                _ => break,
            };
            self.next();
            let right = self.parse_add()?;
            left = Expr::Binary {
                op,
                left: Box::new(left),
                right: Box::new(right),
            };
        }
        Ok(left)
    }

    fn parse_add(&mut self) -> Result<Expr, ApiError> {
        let mut left = self.parse_mul()?;
        loop {
            let op = match self.peek() {
                Token::Plus => BinOp::Add,
                Token::Minus => BinOp::Sub,
                _ => break,
            };
            self.next();
            let right = self.parse_mul()?;
            left = Expr::Binary {
                op,
                left: Box::new(left),
                right: Box::new(right),
            };
        }
        Ok(left)
    }

    fn parse_mul(&mut self) -> Result<Expr, ApiError> {
        let mut left = self.parse_unary()?;
        loop {
            let op = match self.peek() {
                Token::Star => BinOp::Mul,
                Token::Slash => BinOp::Div,
                _ => break,
            };
            self.next();
            let right = self.parse_unary()?;
            left = Expr::Binary {
                op,
                left: Box::new(left),
                right: Box::new(right),
            };
        }
        Ok(left)
    }

    fn parse_unary(&mut self) -> Result<Expr, ApiError> {
        match self.peek() {
            Token::Bang => {
                self.next();
                Ok(Expr::Not(Box::new(self.parse_unary()?)))
            }
            Token::Minus => {
                self.next();
                Ok(Expr::Neg(Box::new(self.parse_unary()?)))
            }
            _ => self.parse_primary(),
        }
    }

    fn parse_primary(&mut self) -> Result<Expr, ApiError> {
        match self.next() {
            Token::Bool(b) => Ok(Expr::Bool(b)),
            Token::Number(n) => Ok(Expr::Number(n)),
            Token::Str(s) => Ok(Expr::Str(s)),
            Token::Ident(name) => {
                if matches!(self.peek(), Token::LParen) {
                    self.next();
                    let mut args = Vec::new();
                    if !matches!(self.peek(), Token::RParen) {
                        loop {
                            args.push(self.parse_expr()?);
                            if matches!(self.peek(), Token::Comma) {
                                self.next();
                            } else {
                                break;
                            }
                        }
                    }
                    if !matches!(self.peek(), Token::RParen) {
                        return Err(ApiError::with_message(
                            ErrorCode::BadRequest,
                            format!("Expected ')' after arguments to {name}"),
                        ));
                    }
                    self.next();
                    Ok(Expr::Call { name, args })
                } else {
                    Ok(Expr::Ident(name))
                }
            }
            Token::LParen => {
                let expr = self.parse_expr()?;
                if !matches!(self.peek(), Token::RParen) {
                    return Err(ApiError::with_message(
                        ErrorCode::BadRequest,
                        "Expected closing ')'",
                    ));
                }
                self.next();
                Ok(expr)
            }
            Token::LBracket => {
                let mut items = Vec::new();
                if !matches!(self.peek(), Token::RBracket) {
                    loop {
                        items.push(self.parse_expr()?);
                        if matches!(self.peek(), Token::Comma) {
                            self.next();
                        } else {
                            break;
                        }
                    }
                }
                if !matches!(self.peek(), Token::RBracket) {
                    return Err(ApiError::with_message(
                        ErrorCode::BadRequest,
                        "Expected closing ']'",
                    ));
                }
                self.next();
                Ok(Expr::Array(items))
            }
            other => Err(ApiError::with_message(
                ErrorCode::BadRequest,
                format!("Unexpected token {other:?} in expression"),
            )),
        }
    }
}

pub struct StreamExpressionEngine {
    consts: HashMap<String, SelValue>,
    health_results: HashMap<String, bool>,
    pub pin_instructions: HashMap<String, String>,
}

impl StreamExpressionEngine {
    pub fn from_context(ctx: &StreamContext, streams: &[ParsedStream]) -> Self {
        let mut consts = HashMap::new();
        consts.insert("streams".to_string(), SelValue::Streams(streams.to_vec()));
        consts.insert("totalStreams".to_string(), SelValue::Streams(streams.to_vec()));
        consts.insert("queryType".to_string(), SelValue::Str(ctx.query_type.clone()));
        consts.insert("isAnime".to_string(), SelValue::Bool(ctx.is_anime));
        consts.insert(
            "season".to_string(),
            SelValue::Number(ctx.season().map(|s| s as f64).unwrap_or(-1.0)),
        );
        consts.insert(
            "episode".to_string(),
            SelValue::Number(ctx.episode().map(|e| e as f64).unwrap_or(-1.0)),
        );

        let meta = ctx.metadata.as_ref();
        consts.insert(
            "title".to_string(),
            SelValue::Str(meta.and_then(|m| m.title.clone()).unwrap_or_default()),
        );
        consts.insert(
            "year".to_string(),
            SelValue::Number(meta.and_then(|m| m.year).unwrap_or(0) as f64),
        );
        consts.insert(
            "yearEnd".to_string(),
            SelValue::Number(meta.and_then(|m| m.year_end).unwrap_or(0) as f64),
        );
        consts.insert(
            "runtime".to_string(),
            SelValue::Number(meta.and_then(|m| m.runtime).unwrap_or(0) as f64),
        );
        consts.insert(
            "daysSinceRelease".to_string(),
            SelValue::Number(meta.and_then(|m| m.days_since_release).unwrap_or(-1) as f64),
        );
        consts.insert(
            "absoluteEpisode".to_string(),
            SelValue::Number(
                meta.and_then(|m| m.absolute_episode)
                    .map(|e| e as f64)
                    .unwrap_or(-1.0),
            ),
        );
        consts.insert(
            "originalLanguage".to_string(),
            SelValue::Str(
                meta.and_then(|m| m.original_language.clone())
                    .unwrap_or_default(),
            ),
        );
        consts.insert(
            "hasSeaDex".to_string(),
            SelValue::Bool(meta.and_then(|m| m.has_seadex).unwrap_or(false)),
        );
        consts.insert(
            "hasNextEpisode".to_string(),
            SelValue::Bool(meta.and_then(|m| m.has_next_episode).unwrap_or(false)),
        );
        consts.insert(
            "daysUntilNextEpisode".to_string(),
            SelValue::Number(
                meta.and_then(|m| m.days_until_next_episode)
                    .unwrap_or(-1) as f64,
            ),
        );
        consts.insert(
            "daysSinceFirstAired".to_string(),
            SelValue::Number(
                meta.and_then(|m| m.days_since_first_aired)
                    .unwrap_or(-1) as f64,
            ),
        );
        consts.insert(
            "daysSinceLastAired".to_string(),
            SelValue::Number(
                meta.and_then(|m| m.days_since_last_aired)
                    .unwrap_or(-1) as f64,
            ),
        );
        consts.insert(
            "latestSeason".to_string(),
            SelValue::Number(
                meta.and_then(|m| m.latest_season)
                    .map(|s| s as f64)
                    .unwrap_or(-1.0),
            ),
        );
        let ongoing = meta.and_then(|m| m.has_next_episode).unwrap_or(false)
            && ctx.season().is_some()
            && ctx.season() == meta.and_then(|m| m.latest_season);
        consts.insert("ongoingSeason".to_string(), SelValue::Bool(ongoing));
        consts.insert(
            "genres".to_string(),
            SelValue::List(
                meta.and_then(|m| m.genres.clone())
                    .unwrap_or_default()
                    .into_iter()
                    .map(SelValue::Str)
                    .collect(),
            ),
        );

        Self {
            consts,
            health_results: ctx.health_results.clone(),
            pin_instructions: HashMap::new(),
        }
    }

    pub fn set_const(&mut self, name: impl Into<String>, value: SelValue) {
        self.consts.insert(name.into(), value);
    }

    pub fn evaluate(&mut self, expression: &str) -> Result<SelValue, ApiError> {
        let tokens = tokenize(expression)?;
        let mut parser = Parser::new(tokens);
        let ast = parser.parse_expr()?;
        self.eval_node(&ast)
    }

    fn eval_node(&mut self, expr: &Expr) -> Result<SelValue, ApiError> {
        match expr {
            Expr::Bool(b) => Ok(SelValue::Bool(*b)),
            Expr::Number(n) => Ok(SelValue::Number(*n)),
            Expr::Str(s) => Ok(SelValue::Str(s.clone())),
            Expr::Ident(name) => Ok(self.consts.get(name).cloned().unwrap_or(SelValue::Null)),
            Expr::Array(items) => {
                let mut out = Vec::with_capacity(items.len());
                for item in items {
                    out.push(self.eval_node(item)?);
                }
                Ok(SelValue::List(out))
            }
            Expr::Not(inner) => Ok(SelValue::Bool(!self.eval_node(inner)?.is_truthy())),
            Expr::Neg(inner) => Ok(SelValue::Number(-self.eval_node(inner)?.as_f64())),
            Expr::Ternary {
                cond,
                then_expr,
                else_expr,
            } => {
                if self.eval_node(cond)?.is_truthy() {
                    self.eval_node(then_expr)
                } else {
                    self.eval_node(else_expr)
                }
            }
            Expr::Binary { op, left, right } => {
                match op {
                    BinOp::And => {
                        let l = self.eval_node(left)?;
                        if !l.is_truthy() {
                            return Ok(SelValue::Bool(false));
                        }
                        let r = self.eval_node(right)?;
                        return Ok(SelValue::Bool(r.is_truthy()));
                    }
                    BinOp::Or => {
                        let l = self.eval_node(left)?;
                        if l.is_truthy() {
                            return Ok(SelValue::Bool(true));
                        }
                        let r = self.eval_node(right)?;
                        return Ok(SelValue::Bool(r.is_truthy()));
                    }
                    _ => {}
                }
                let l = self.eval_node(left)?;
                let r = self.eval_node(right)?;
                Ok(eval_binary(*op, l, r))
            }
            Expr::Call { name, args } => {
                let mut eval_args = Vec::with_capacity(args.len());
                for a in args {
                    eval_args.push(self.eval_node(a)?);
                }
                self.call_function(name, eval_args)
            }
        }
    }

    fn call_function(&mut self, name: &str, args: Vec<SelValue>) -> Result<SelValue, ApiError> {
        let lower = name.to_lowercase();
        match lower.as_str() {
            "health" => {
                let id = args.first().map(|v| v.as_string().to_lowercase()).unwrap_or_default();
                Ok(SelValue::Bool(
                    self.health_results.get(&id).copied().unwrap_or(false),
                ))
            }
            "count" => match args.first() {
                Some(SelValue::Streams(v)) => Ok(SelValue::Number(v.len() as f64)),
                Some(SelValue::List(v)) => Ok(SelValue::Number(v.len() as f64)),
                Some(SelValue::Str(s)) => Ok(SelValue::Number(s.len() as f64)),
                _ => Ok(SelValue::Number(0.0)),
            },
            "slice" => {
                let start = args.get(1).map(|v| v.as_f64() as isize).unwrap_or(0);
                let end = args.get(2).map(|v| v.as_f64() as isize);
                match args.first() {
                    Some(SelValue::Streams(v)) => {
                        let s = clamp_index(start, v.len());
                        let e = end.map(|e| clamp_index(e, v.len())).unwrap_or(v.len());
                        let sliced = if s < e { v[s..e].to_vec() } else { Vec::new() };
                        Ok(SelValue::Streams(sliced))
                    }
                    Some(SelValue::List(v)) => {
                        let s = clamp_index(start, v.len());
                        let e = end.map(|e| clamp_index(e, v.len())).unwrap_or(v.len());
                        let sliced = if s < e { v[s..e].to_vec() } else { Vec::new() };
                        Ok(SelValue::List(sliced))
                    }
                    _ => Ok(SelValue::Streams(Vec::new())),
                }
            }
            "first" => match args.first() {
                Some(SelValue::Streams(v)) => Ok(SelValue::Streams(v.iter().take(1).cloned().collect())),
                Some(SelValue::List(v)) => Ok(v.first().cloned().unwrap_or(SelValue::Null)),
                _ => Ok(SelValue::Null),
            },
            "last" => match args.first() {
                Some(SelValue::Streams(v)) => {
                    Ok(SelValue::Streams(v.last().into_iter().cloned().collect()))
                }
                Some(SelValue::List(v)) => Ok(v.last().cloned().unwrap_or(SelValue::Null)),
                _ => Ok(SelValue::Null),
            },
            "reverse" => match args.first() {
                Some(SelValue::Streams(v)) => {
                    let mut out = v.clone();
                    out.reverse();
                    Ok(SelValue::Streams(out))
                }
                Some(SelValue::List(v)) => {
                    let mut out = v.clone();
                    out.reverse();
                    Ok(SelValue::List(out))
                }
                _ => Ok(SelValue::Streams(Vec::new())),
            },
            "merge" => {
                let mut seen = HashSet::new();
                let mut merged = Vec::new();
                for arg in args {
                    if let SelValue::Streams(v) = arg {
                        for s in v {
                            if seen.insert(s.id.clone()) {
                                merged.push(s);
                            }
                        }
                    }
                }
                Ok(SelValue::Streams(merged))
            }
            "uniq" => match args.first() {
                Some(SelValue::Streams(v)) => {
                    let mut seen = HashSet::new();
                    let out = v
                        .iter()
                        .filter(|s| seen.insert(s.id.clone()))
                        .cloned()
                        .collect();
                    Ok(SelValue::Streams(out))
                }
                _ => Ok(SelValue::Streams(Vec::new())),
            },
            "pin" => {
                let pos = args
                    .get(1)
                    .map(|v| v.as_string())
                    .unwrap_or_else(|| "top".to_string());
                if let Some(SelValue::Streams(v)) = args.first() {
                    for s in v {
                        self.pin_instructions.insert(s.id.clone(), pos.clone());
                    }
                    Ok(SelValue::Streams(v.clone()))
                } else {
                    Ok(SelValue::Streams(Vec::new()))
                }
            }
            // Stream attribute filters
            "cached" => Ok(filter_streams(&args, |s| {
                s.service.as_ref().map(|sv| sv.cached).unwrap_or(false)
            })),
            "uncached" => Ok(filter_streams(&args, |s| {
                s.service.as_ref().map(|sv| !sv.cached).unwrap_or(false)
            })),
            "library" => Ok(filter_streams(&args, |s| s.library == Some(true))),
            "private" => Ok(filter_streams(&args, |s| {
                s.torrent.as_ref().and_then(|t| t.private) == Some(true)
            })),
            "seasonpack" => Ok(filter_streams(&args, |s| {
                s.parsed_file.as_ref().and_then(|p| p.season_pack) == Some(true)
            })),
            "seadex" => Ok(filter_streams(&args, |s| {
                s.seadex.as_ref().map(|sd| sd.is_seadex).unwrap_or(false)
            })),
            "seadexbest" => Ok(filter_streams(&args, |s| {
                s.seadex.as_ref().map(|sd| sd.is_best).unwrap_or(false)
            })),
            "proxied" => Ok(filter_streams(&args, |s| s.proxied == Some(true))),
            "resolution" => {
                let targets = collect_string_args(&args[1..]);
                Ok(filter_streams(&args, |s| {
                    let res = s
                        .parsed_file
                        .as_ref()
                        .and_then(|p| p.resolution.as_deref())
                        .unwrap_or("Unknown")
                        .to_lowercase();
                    targets.iter().any(|t| t.to_lowercase() == res)
                }))
            }
            "quality" => {
                let targets = collect_string_args(&args[1..]);
                Ok(filter_streams(&args, |s| {
                    let q = s
                        .parsed_file
                        .as_ref()
                        .and_then(|p| p.quality.as_deref())
                        .unwrap_or("Unknown")
                        .to_lowercase();
                    targets.iter().any(|t| t.to_lowercase() == q)
                }))
            }
            "encode" => {
                let targets = collect_string_args(&args[1..]);
                Ok(filter_streams(&args, |s| {
                    let enc = s
                        .parsed_file
                        .as_ref()
                        .and_then(|p| p.encode.as_deref())
                        .unwrap_or("Unknown")
                        .to_lowercase();
                    targets.iter().any(|t| t.to_lowercase() == enc)
                }))
            }
            "visualtag" => {
                let targets = collect_string_args(&args[1..]);
                Ok(filter_streams(&args, |s| {
                    s.parsed_file
                        .as_ref()
                        .map(|p| {
                            p.visual_tags
                                .iter()
                                .any(|vt| targets.iter().any(|t| t.eq_ignore_ascii_case(vt)))
                        })
                        .unwrap_or(false)
                }))
            }
            "audiotag" => {
                let targets = collect_string_args(&args[1..]);
                Ok(filter_streams(&args, |s| {
                    s.parsed_file
                        .as_ref()
                        .map(|p| {
                            p.audio_tags
                                .iter()
                                .any(|at| targets.iter().any(|t| t.eq_ignore_ascii_case(at)))
                        })
                        .unwrap_or(false)
                }))
            }
            "audiochannel" => {
                let targets = collect_string_args(&args[1..]);
                Ok(filter_streams(&args, |s| {
                    s.parsed_file
                        .as_ref()
                        .map(|p| {
                            p.audio_channels
                                .iter()
                                .any(|ac| targets.iter().any(|t| t.eq_ignore_ascii_case(ac)))
                        })
                        .unwrap_or(false)
                }))
            }
            "language" => {
                let targets = collect_string_args(&args[1..]);
                Ok(filter_streams(&args, |s| {
                    s.parsed_file
                        .as_ref()
                        .map(|p| {
                            p.languages
                                .iter()
                                .any(|l| targets.iter().any(|t| t.eq_ignore_ascii_case(l)))
                        })
                        .unwrap_or(false)
                }))
            }
            "streamtype" => {
                let targets = collect_string_args(&args[1..]);
                Ok(filter_streams(&args, |s| {
                    targets.iter().any(|t| t.eq_ignore_ascii_case(&s.stream_type))
                }))
            }
            "service" => {
                let targets = collect_string_args(&args[1..]);
                Ok(filter_streams(&args, |s| {
                    s.service
                        .as_ref()
                        .map(|sv| targets.iter().any(|t| t.eq_ignore_ascii_case(&sv.id)))
                        .unwrap_or(false)
                }))
            }
            "addon" => {
                let targets = collect_string_args(&args[1..]);
                Ok(filter_streams(&args, |s| {
                    targets
                        .iter()
                        .any(|t| t.eq_ignore_ascii_case(&s.addon.name) || t == &s.addon.preset.id)
                }))
            }
            "releasegroup" => {
                let targets = collect_string_args(&args[1..]);
                Ok(filter_streams(&args, |s| {
                    s.parsed_file
                        .as_ref()
                        .and_then(|p| p.release_group.as_deref())
                        .map(|rg| targets.iter().any(|t| t.eq_ignore_ascii_case(rg)))
                        .unwrap_or(false)
                }))
            }
            "indexer" => {
                let targets = collect_string_args(&args[1..]);
                Ok(filter_streams(&args, |s| {
                    s.indexer
                        .as_deref()
                        .map(|idx| targets.iter().any(|t| t.eq_ignore_ascii_case(idx)))
                        .unwrap_or(false)
                }))
            }
            "regexmatched" => {
                let targets = collect_string_args(&args[1..]);
                Ok(filter_streams(&args, |s| match &s.regex_matched {
                    Some(rm) => {
                        if targets.is_empty() {
                            true
                        } else {
                            rm.name
                                .as_deref()
                                .map(|n| targets.iter().any(|t| t == n))
                                .unwrap_or(false)
                        }
                    }
                    None => false,
                }))
            }
            "size" => {
                let min = args.get(1).map(|v| v.as_f64()).unwrap_or(0.0);
                let max = args.get(2).map(|v| v.as_f64()).unwrap_or(f64::INFINITY);
                Ok(filter_streams(&args, |s| {
                    s.size
                        .map(|sz| (sz as f64) >= min && (sz as f64) <= max)
                        .unwrap_or(false)
                }))
            }
            "seeders" => {
                let min = args.get(1).map(|v| v.as_f64()).unwrap_or(0.0);
                let max = args.get(2).map(|v| v.as_f64()).unwrap_or(f64::INFINITY);
                Ok(filter_streams(&args, |s| {
                    s.torrent
                        .as_ref()
                        .and_then(|t| t.seeders)
                        .map(|sd| (sd as f64) >= min && (sd as f64) <= max)
                        .unwrap_or(false)
                }))
            }
            "age" => {
                let min = args.get(1).map(|v| v.as_f64()).unwrap_or(0.0);
                let max = args.get(2).map(|v| v.as_f64()).unwrap_or(f64::INFINITY);
                Ok(filter_streams(&args, |s| {
                    s.age.map(|a| a >= min && a <= max).unwrap_or(false)
                }))
            }
            "bitrate" => {
                let min = args.get(1).map(|v| v.as_f64()).unwrap_or(0.0);
                let max = args.get(2).map(|v| v.as_f64()).unwrap_or(f64::INFINITY);
                Ok(filter_streams(&args, |s| {
                    s.bitrate
                        .map(|b| (b as f64) >= min && (b as f64) <= max)
                        .unwrap_or(false)
                }))
            }
            // Math helpers
            "sum" => Ok(SelValue::Number(collect_numbers(&args).into_iter().sum())),
            "mean" | "avg" => {
                let nums = collect_numbers(&args);
                if nums.is_empty() {
                    Ok(SelValue::Number(0.0))
                } else {
                    Ok(SelValue::Number(nums.iter().sum::<f64>() / nums.len() as f64))
                }
            }
            "min" => {
                let nums = collect_numbers(&args);
                Ok(SelValue::Number(
                    nums.into_iter().fold(f64::INFINITY, f64::min),
                ))
            }
            "max" => {
                let nums = collect_numbers(&args);
                Ok(SelValue::Number(
                    nums.into_iter().fold(f64::NEG_INFINITY, f64::max),
                ))
            }
            "median" => {
                let mut nums = collect_numbers(&args);
                if nums.is_empty() {
                    return Ok(SelValue::Number(0.0));
                }
                nums.sort_by(|a, b| a.total_cmp(b));
                let mid = nums.len() / 2;
                let res = if nums.len() % 2 == 0 {
                    (nums[mid - 1] + nums[mid]) / 2.0
                } else {
                    nums[mid]
                };
                Ok(SelValue::Number(res))
            }
            "floor" => Ok(SelValue::Number(
                args.first().map(|v| v.as_f64().floor()).unwrap_or(0.0),
            )),
            "ceil" => Ok(SelValue::Number(
                args.first().map(|v| v.as_f64().ceil()).unwrap_or(0.0),
            )),
            "round" => Ok(SelValue::Number(
                args.first().map(|v| v.as_f64().round()).unwrap_or(0.0),
            )),
            "sqrt" => Ok(SelValue::Number(
                args.first().map(|v| v.as_f64().sqrt()).unwrap_or(0.0),
            )),
            "abs" => Ok(SelValue::Number(
                args.first().map(|v| v.as_f64().abs()).unwrap_or(0.0),
            )),
            _ => Ok(SelValue::Null),
        }
    }
}

fn clamp_index(idx: isize, len: usize) -> usize {
    if idx < 0 {
        len.saturating_sub(idx.unsigned_abs())
    } else {
        (idx as usize).min(len)
    }
}

fn filter_streams<F>(args: &[SelValue], pred: F) -> SelValue
where
    F: Fn(&ParsedStream) -> bool,
{
    if let Some(SelValue::Streams(streams)) = args.first() {
        SelValue::Streams(streams.iter().filter(|s| pred(s)).cloned().collect())
    } else {
        SelValue::Streams(Vec::new())
    }
}

fn collect_string_args(args: &[SelValue]) -> Vec<String> {
    let mut out = Vec::new();
    for a in args {
        match a {
            SelValue::List(items) => {
                for item in items {
                    out.push(item.as_string());
                }
            }
            other => out.push(other.as_string()),
        }
    }
    out
}

fn collect_numbers(args: &[SelValue]) -> Vec<f64> {
    let mut out = Vec::new();
    for a in args {
        match a {
            SelValue::List(items) => {
                for item in items {
                    out.push(item.as_f64());
                }
            }
            SelValue::Number(n) => out.push(*n),
            _ => {}
        }
    }
    out
}

fn eval_binary(op: BinOp, left: SelValue, right: SelValue) -> SelValue {
    match op {
        BinOp::Add => SelValue::Number(left.as_f64() + right.as_f64()),
        BinOp::Sub => SelValue::Number(left.as_f64() - right.as_f64()),
        BinOp::Mul => SelValue::Number(left.as_f64() * right.as_f64()),
        BinOp::Div => {
            let r = right.as_f64();
            SelValue::Number(if r == 0.0 { 0.0 } else { left.as_f64() / r })
        }
        BinOp::Eq => SelValue::Bool(values_equal(&left, &right)),
        BinOp::Ne => SelValue::Bool(!values_equal(&left, &right)),
        BinOp::Lt => SelValue::Bool(left.as_f64() < right.as_f64()),
        BinOp::Le => SelValue::Bool(left.as_f64() <= right.as_f64()),
        BinOp::Gt => SelValue::Bool(left.as_f64() > right.as_f64()),
        BinOp::Ge => SelValue::Bool(left.as_f64() >= right.as_f64()),
        BinOp::Contains => SelValue::Bool(
            left.as_string()
                .to_lowercase()
                .contains(&right.as_string().to_lowercase()),
        ),
        BinOp::In => match right {
            SelValue::List(items) => SelValue::Bool(items.iter().any(|x| values_equal(&left, x))),
            SelValue::Str(s) => SelValue::Bool(s.contains(&left.as_string())),
            _ => SelValue::Bool(false),
        },
        BinOp::And => SelValue::Bool(left.is_truthy() && right.is_truthy()),
        BinOp::Or => SelValue::Bool(left.is_truthy() || right.is_truthy()),
    }
}

fn values_equal(a: &SelValue, b: &SelValue) -> bool {
    match (a, b) {
        (SelValue::Number(x), SelValue::Number(y)) => (x - y).abs() < f64::EPSILON,
        (SelValue::Bool(x), SelValue::Bool(y)) => x == y,
        (SelValue::Null, SelValue::Null) => true,
        _ => a.as_string().eq_ignore_ascii_case(&b.as_string()),
    }
}

pub fn select_streams(
    streams: &[ParsedStream],
    expression: &str,
    ctx: &StreamContext,
) -> Result<(Vec<ParsedStream>, HashMap<String, String>), ApiError> {
    let mut engine = StreamExpressionEngine::from_context(ctx, streams);
    let val = engine.evaluate(expression)?;
    let selected = match val {
        SelValue::Streams(v) => v,
        _ => Vec::new(),
    };
    Ok((selected, engine.pin_instructions))
}

pub fn evaluate_expression_bool(
    streams: &[ParsedStream],
    expression: &str,
    ctx: &StreamContext,
) -> Result<bool, ApiError> {
    let mut engine = StreamExpressionEngine::from_context(ctx, streams);
    let val = engine.evaluate(expression)?;
    Ok(val.is_truthy())
}
