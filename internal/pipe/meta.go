package pipe

import (
	"mime"
	"path"
	"strings"
)

var mediaTypeExts = map[string]string{
	"text/plain":                   ".txt",
	"text/html":                    ".html",
	"text/xml":                     ".xml",
	"application/json":             ".json",
	"image/png":                    ".png",
	"image/jpeg":                   ".jpg",
	"image/gif":                    ".gif",
	"image/webp":                   ".webp",
	"image/bmp":                    ".bmp",
	"image/x-icon":                 ".ico",
	"image/svg+xml":                ".svg",
	"application/pdf":              ".pdf",
	"application/zip":              ".zip",
	"application/x-gzip":           ".gz",
	"application/x-rar-compressed": ".rar",
	"audio/mpeg":                   ".mp3",
	"audio/wave":                   ".wav",
	"audio/ogg":                    ".ogg",
	"video/mp4":                    ".mp4",
	"video/webm":                   ".webm",
}

func contentTypeFromName(name string) string {
	if ext := path.Ext(name); ext != "" {
		return mime.TypeByExtension(ext)
	}
	return ""
}

func extForContentType(ct string) string {
	mediaType, _, err := mime.ParseMediaType(ct)
	if err != nil {
		mediaType, _, _ = strings.Cut(ct, ";")
		mediaType = strings.TrimSpace(mediaType)
	}
	if ext, ok := mediaTypeExts[strings.ToLower(mediaType)]; ok {
		return ext
	}
	return ".bin"
}
