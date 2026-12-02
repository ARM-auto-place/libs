package localization

import "github.com/ARM-auto-place/libs/pkg/errors"

// Использовать так:
// func LocalizationMiddleware(next http.Handler) http.Handler {
//     return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
//         lang := localization.NormalizeLanguage(
//             r.Header.Get("Accept-Language"),
//         )

//         ctx := context.WithValue(
//             r.Context(),
//             "language",
//             lang,
//         )

//	        next.ServeHTTP(w, r.WithContext(ctx))
//	    })
//	}
var translations = map[Language]map[int]string{
	Russian: {
		errors.UserNotFound:  "Пользователь не найден",
		errors.InternalError: "Внутренняя ошибка",
	},
	English: {
		errors.UserNotFound:  "User not found",
		errors.InternalError: "Internal error",
	},
	Armenia: {
		errors.UserNotFound:  "User not found",
		errors.InternalError: "Internal error",
	},
}

func Translate(code int, lang Language) string {
	langTranslations, ok := translations[lang]
	if !ok {
		langTranslations = translations[English]
	}

	message, ok := langTranslations[code]
	if !ok {
		return translations[English][errors.InternalError]
	}

	return message
}
