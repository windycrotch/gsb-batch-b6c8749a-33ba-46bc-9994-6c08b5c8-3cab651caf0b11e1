package src

import (
	"strings"
	"unicode/utf8"
)

const (
	// TelegramMessageLimit is the maximum number of visible characters in a
	// Telegram text message.
	TelegramMessageLimit = 4096
	// TelegramCaptionLimit is the maximum number of visible characters in a
	// media caption.
	TelegramCaptionLimit = 1024
)

// htmlTagName extracts the tag name from a full tag like "<a href=\"x\">" or "</b>".
func htmlTagName(tag string) string {
	inner := strings.TrimPrefix(tag, "<")
	inner = strings.TrimSuffix(inner, ">")
	inner = strings.TrimPrefix(inner, "/")
	if idx := strings.IndexAny(inner, " \t\n"); idx != -1 {
		inner = inner[:idx]
	}
	return inner
}

// updateHTMLTagStack applies a full tag ("<b>", "</b>", "<br/>") to the stack
// of currently open tags.
func updateHTMLTagStack(stack *[]string, tag string) {
	inner := tag[1 : len(tag)-1]
	if strings.HasPrefix(inner, "/") {
		name := strings.TrimSpace(inner[1:])
		for i := len(*stack) - 1; i >= 0; i-- {
			if htmlTagName((*stack)[i]) == name {
				*stack = append((*stack)[:i], (*stack)[i+1:]...)
				return
			}
		}
		return
	}
	if strings.HasSuffix(inner, "/") {
		return
	}
	*stack = append(*stack, tag)
}

// SplitHTMLMessage splits text into parts of at most limit visible characters
// each (HTML tags are not counted). Open tags are closed at the end of every
// part and reopened at the beginning of the next one, so every part is valid
// Telegram HTML on its own.
func SplitHTMLMessage(text string, limit int) []string {
	if limit <= 0 || CountVisibleCharacters(text) <= limit {
		return []string{text}
	}

	var parts []string
	var current strings.Builder
	var openTags []string
	visible := 0

	flush := func() {
		var closing strings.Builder
		for i := len(openTags) - 1; i >= 0; i-- {
			closing.WriteString("</" + htmlTagName(openTags[i]) + ">")
		}
		parts = append(parts, current.String()+closing.String())
		current.Reset()
		for _, tag := range openTags {
			current.WriteString(tag)
		}
		visible = 0
	}

	for i := 0; i < len(text); {
		if text[i] == '<' {
			if end := strings.Index(text[i:], ">"); end != -1 {
				tag := text[i : i+end+1]
				current.WriteString(tag)
				updateHTMLTagStack(&openTags, tag)
				i += end + 1
				continue
			}
		}
		r, size := utf8.DecodeRuneInString(text[i:])
		current.WriteRune(r)
		i += size
		visible++
		if visible >= limit {
			flush()
		}
	}
	if visible > 0 {
		parts = append(parts, current.String())
	}
	return parts
}
