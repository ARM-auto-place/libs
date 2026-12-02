package localization

type Language string

const (
    Russian  Language = "ru"
    English  Language = "en"
    Armenia    Language = "am"
)

func NormalizeLanguage(lang string) Language {
    switch lang {
    case "ru", "ru-RU":
        return Russian
    case "am":
        return Armenia
    default:
        return English
    }
}