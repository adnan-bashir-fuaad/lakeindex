// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.workload

import java.nio.charset.StandardCharsets
import java.security.MessageDigest
import java.util.Locale

import lakeindex.model.QueryFingerprint

/** Typed failure of the literal redactor. A query that cannot be scanned is malformed input. */
sealed trait SqlNormalizationError extends Product with Serializable {
  def detail: String
}

object SqlNormalizationError {

  final case class EmptyQuery() extends SqlNormalizationError {
    override def detail: String = "query text is empty"
  }

  final case class UnterminatedLiteral(offset: Int) extends SqlNormalizationError {
    override def detail: String = s"unterminated string literal at offset $offset"
  }

  final case class UnterminatedQuotedIdentifier(offset: Int) extends SqlNormalizationError {
    override def detail: String = s"unterminated quoted identifier at offset $offset"
  }

  final case class UnterminatedComment(offset: Int) extends SqlNormalizationError {
    override def detail: String = s"unterminated block comment at offset $offset"
  }
}

/** A query reduced to a literal-free, whitespace-canonical form.
  *
  * `redactedSql` is the only query text LakeIndex persists or logs. The fingerprint is a SHA-256 of
  * that same canonical form, so two executions that differ only in literal values share one
  * fingerprint. Canonicalization lowercases unquoted words (SQL identifiers are case-insensitive
  * when unquoted), strips comments, replaces every literal with `?`, collapses repeated
  * comma-separated placeholders (an `IN` list of any size becomes one placeholder), and uses a
  * single space between tokens. Quoted identifiers are preserved verbatim because their case is
  * significant.
  */
final case class NormalizedQuery(redactedSql: String, fingerprint: QueryFingerprint)

/** Literal redaction that runs before any query text reaches persistence or a log.
  *
  * The scanner is deliberately conservative: anything it cannot classify safely becomes a
  * placeholder rather than being copied through. Comments are removed because they routinely
  * contain copied literals. It never uses the raw query in an error message.
  */
object SqlRedactor {

  private sealed trait TokenKind
  private object TokenKind {
    case object Word extends TokenKind
    case object Quoted extends TokenKind
    case object Literal extends TokenKind
    case object Punct extends TokenKind
  }

  private final case class Token(text: String, kind: TokenKind)

  def normalize(sql: String): Either[SqlNormalizationError, NormalizedQuery] = {
    val trimmed = sql.trim
    if (trimmed.isEmpty) Left(SqlNormalizationError.EmptyQuery())
    else
      tokenize(sql).map { tokens =>
        val canonical = render(collapseLiteralLists(tokens))
        NormalizedQuery(canonical, QueryFingerprint(sha256(canonical)))
      }
  }

  private def tokenize(sql: String): Either[SqlNormalizationError, Vector[Token]] = {
    val tokens = Vector.newBuilder[Token]
    val length = sql.length
    var index = 0
    // Tracks the previous significant token. A sign is unary only when it appears where an
    // operand is expected; otherwise it is the subtraction operator.
    var previous: Option[Token] = None

    def operandBefore: Boolean =
      previous.exists { token =>
        token.kind == TokenKind.Word || token.kind == TokenKind.Quoted ||
        token.kind == TokenKind.Literal ||
        (token.kind == TokenKind.Punct && (token.text == ")" || token.text == "]"))
      }

    def emit(text: String, kind: TokenKind): Unit = {
      val token = Token(text, kind)
      tokens += token
      previous = Some(token)
    }

    while (index < length) {
      val c = sql.charAt(index)

      if (c.isWhitespace) {
        index += 1
      } else if (c == '-' && index + 1 < length && sql.charAt(index + 1) == '-') {
        index += 2
        while (index < length && sql.charAt(index) != '\n' && sql.charAt(index) != '\r') index += 1
      } else if (c == '/' && index + 1 < length && sql.charAt(index + 1) == '*') {
        val start = index
        var depth = 1
        index += 2
        while (index < length && depth > 0) {
          if (sql.charAt(index) == '/' && index + 1 < length && sql.charAt(index + 1) == '*') {
            depth += 1
            index += 2
          } else if (
            sql.charAt(index) == '*' && index + 1 < length && sql.charAt(index + 1) == '/'
          ) {
            depth -= 1
            index += 2
          } else index += 1
        }
        if (depth > 0) return Left(SqlNormalizationError.UnterminatedComment(start))
      } else if (c == '\'') {
        val start = index
        index += 1
        var closed = false
        while (index < length && !closed) {
          if (sql.charAt(index) == '\'') {
            if (index + 1 < length && sql.charAt(index + 1) == '\'') index += 2
            else {
              index += 1
              closed = true
            }
          } else index += 1
        }
        if (!closed) return Left(SqlNormalizationError.UnterminatedLiteral(start))
        emit("?", TokenKind.Literal)
      } else if (c == '"' || c == '`') {
        val start = index
        val quote = c
        val builder = new StringBuilder
        builder.append(quote)
        index += 1
        var closed = false
        while (index < length && !closed) {
          val current = sql.charAt(index)
          if (current == quote) {
            if (index + 1 < length && sql.charAt(index + 1) == quote) {
              builder.append(quote).append(quote)
              index += 2
            } else {
              builder.append(quote)
              index += 1
              closed = true
            }
          } else {
            builder.append(current)
            index += 1
          }
        }
        if (!closed) return Left(SqlNormalizationError.UnterminatedQuotedIdentifier(start))
        emit(builder.toString(), TokenKind.Quoted)
      } else if (c.isDigit || (c == '.' && index + 1 < length && sql.charAt(index + 1).isDigit)) {
        index = consumeNumber(sql, index)
        emit("?", TokenKind.Literal)
      } else if (
        (c == '+' || c == '-') &&
        index + 1 < length &&
        (sql.charAt(index + 1).isDigit ||
          (sql.charAt(index + 1) == '.' && index + 2 < length && sql.charAt(index + 2).isDigit)) &&
        !operandBefore
      ) {
        // Unary sign: fold it into the numeric literal so `-1` and `1` share a fingerprint shape.
        index = consumeNumber(sql, index + 1)
        emit("?", TokenKind.Literal)
      } else if (isWordStart(c)) {
        val start = index
        index += 1
        while (index < length && isWordPart(sql.charAt(index))) index += 1
        emit(sql.substring(start, index).toLowerCase(Locale.ROOT), TokenKind.Word)
      } else {
        val two = if (index + 1 < length) sql.substring(index, index + 2) else ""
        val three = if (index + 2 < length) sql.substring(index, index + 3) else ""
        val text =
          if (three == "->>") three
          else if (Set("::", "<=", ">=", "<>", "!=", "||", "->", "=>", "~*").contains(two)) {
            if (two == "!=") "<>" else two
          } else c.toString
        index += text.length
        emit(text, TokenKind.Punct)
      }
    }

    Right(tokens.result())
  }

  private def consumeNumber(sql: String, from: Int): Int = {
    val length = sql.length
    var index = from
    while (index < length && sql.charAt(index).isDigit) index += 1
    if (index < length && sql.charAt(index) == '.') {
      index += 1
      while (index < length && sql.charAt(index).isDigit) index += 1
    }
    if (index < length && (sql.charAt(index) == 'e' || sql.charAt(index) == 'E')) {
      val exponentStart = index
      index += 1
      if (index < length && (sql.charAt(index) == '+' || sql.charAt(index) == '-')) index += 1
      if (index < length && sql.charAt(index).isDigit) {
        while (index < length && sql.charAt(index).isDigit) index += 1
      } else index = exponentStart
    }
    index
  }

  private def isWordStart(c: Char): Boolean =
    c.isLetter || c == '_' || c == '$'

  private def isWordPart(c: Char): Boolean =
    c.isLetterOrDigit || c == '_' || c == '$'

  /** Collapse `(?, ?, ...)` to `(?)`; literal arity does not identify a query shape. */
  private def collapseLiteralLists(tokens: Vector[Token]): Vector[Token] = {
    val result = Vector.newBuilder[Token]
    var index = 0
    while (index < tokens.length) {
      val current = tokens(index)
      if (current.kind == TokenKind.Punct && current.text == "(") {
        var cursor = index + 1
        var sawPlaceholder = false
        var onlyList = true
        while (cursor < tokens.length && onlyList && tokens(cursor).text != ")") {
          val token = tokens(cursor)
          if (token.kind == TokenKind.Literal && token.text == "?") sawPlaceholder = true
          else if (!(token.kind == TokenKind.Punct && token.text == ",")) onlyList = false
          if (onlyList) cursor += 1
        }
        if (onlyList && sawPlaceholder && cursor < tokens.length && tokens(cursor).text == ")") {
          result += current
          result += Token("?", TokenKind.Literal)
          result += tokens(cursor)
          index = cursor + 1
        } else {
          result += current
          index += 1
        }
      } else {
        result += current
        index += 1
      }
    }
    result.result()
  }

  private def render(tokens: Vector[Token]): String = {
    val builder = new StringBuilder
    var previous: Option[Token] = None

    def noSpaceBefore(token: Token): Boolean =
      token.kind == TokenKind.Punct &&
        (token.text == ")" || token.text == "]" || token.text == "," ||
          token.text == "." || token.text == "::" || token.text == "[")

    def noSpaceAfter(token: Token): Boolean =
      token.kind == TokenKind.Punct &&
        (token.text == "(" || token.text == "[" || token.text == "." || token.text == "::")

    /** A word followed by `(` is a function call; anything else keeps the operator spacing. */
    def isCallParen(token: Token, prior: Token): Boolean =
      token.kind == TokenKind.Punct && token.text == "(" &&
        (prior.kind == TokenKind.Word || prior.kind == TokenKind.Quoted)

    tokens.foreach { token =>
      previous match {
        case None => ()
        case Some(prior) =>
          if (!isCallParen(token, prior) && !noSpaceBefore(token) && !noSpaceAfter(prior))
            builder.append(' ')
      }
      builder.append(token.text)
      previous = Some(token)
    }
    builder.toString()
  }

  private def sha256(value: String): String =
    MessageDigest
      .getInstance("SHA-256")
      .digest(value.getBytes(StandardCharsets.UTF_8))
      .map(byte => f"${byte & 0xff}%02x")
      .mkString
}
