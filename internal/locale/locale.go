package locale

import "strings"

const Default = "en-IN"

var supportedByCode = map[string]string{
	"en": "en-IN", "en-in": "en-IN",
	"hi": "hi-IN", "hi-in": "hi-IN",
	"ta": "ta-IN", "ta-in": "ta-IN",
	"te": "te-IN", "te-in": "te-IN",
	"bn": "bn-IN", "bn-in": "bn-IN",
	"or": "or-IN", "or-in": "or-IN",
	"mr": "mr-IN", "mr-in": "mr-IN",
	"gu": "gu-IN", "gu-in": "gu-IN",
	"kn": "kn-IN", "kn-in": "kn-IN",
	"ml": "ml-IN", "ml-in": "ml-IN",
}

func Normalize(value, fallback string) string {
	value = strings.TrimSpace(value)
	if value == "" {
		return fallback
	}
	key := strings.ToLower(strings.ReplaceAll(value, "_", "-"))
	if canonical, ok := supportedByCode[key]; ok {
		return canonical
	}
	if idx := strings.Index(key, "-"); idx > 0 {
		if canonical, ok := supportedByCode[key[:idx]]; ok {
			return canonical
		}
	}
	return fallback
}

func BaseLanguage(value string) string {
	canonical := Normalize(value, Default)
	if idx := strings.Index(canonical, "-"); idx > 0 {
		return strings.ToLower(canonical[:idx])
	}
	return strings.ToLower(canonical)
}
