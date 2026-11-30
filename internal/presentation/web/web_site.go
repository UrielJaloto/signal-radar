package web

import "net/http"

func NewSite(pages *Pages, login *LoginHandler, assets *StaticFiles) http.Handler {
	serveMux := http.NewServeMux()
	serveMux.HandleFunc("GET /auth/login", login.StartLogin)
	serveMux.HandleFunc("GET /auth/callback", login.FinishLogin)
	serveMux.HandleFunc("POST /auth/logout", login.Logout)
	serveMux.Handle("GET /static/", assets)
	serveMux.Handle("/", pages)
	return serveMux
}
