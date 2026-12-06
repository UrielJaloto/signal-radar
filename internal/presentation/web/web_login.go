package web

import (
	"context"
	"crypto/subtle"
	"errors"
	"net/http"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/services/authentication"
	"github.com/UrielJaloto/signal-radar/internal/services/signin"
)

const (
	loginCookieName   = "radar_login"
	loginCookiePath   = "/auth"
	loginLifetime     = 600
	csrfHeaderName    = "X-CSRF-Token"
	csrfFieldName     = "csrf_token"
	maximumLogoutBody = 4096
)

type SignInFlow interface {
	StartLogin() (signin.LoginStart, error)
	OpenSession(ctx context.Context, value string) (signin.Session, error)
	RevokeSession(ctx context.Context, session signin.Session) error
	BuildLogoutURL(session signin.Session) (string, error)
}

type LoginCompleter interface {
	CompleteLogin(ctx context.Context, input authentication.LoginInput) (string, error)
}

type LoginHandler struct {
	flow     SignInFlow
	logins   LoginCompleter
	ids      IDGenerator
	lifetime time.Duration
}

func NewLoginHandler(flow SignInFlow, logins LoginCompleter, ids IDGenerator, lifetime time.Duration) *LoginHandler {
	return &LoginHandler{flow: flow, logins: logins, ids: ids, lifetime: lifetime}
}

func (h *LoginHandler) StartLogin(writer http.ResponseWriter, request *http.Request) {
	start, err := h.flow.StartLogin()
	if err != nil {
		writeFailure(writer, err)
		return
	}
	http.SetCookie(writer, buildCookie(loginCookieName, start.LoginCookie, loginCookiePath, loginLifetime))
	http.Redirect(writer, request, start.AuthorizationURL, http.StatusFound)
}

func (h *LoginHandler) FinishLogin(writer http.ResponseWriter, request *http.Request) {
	cookie, err := request.Cookie(loginCookieName)
	if err != nil {
		http.Redirect(writer, request, loginPath, http.StatusSeeOther)
		return
	}
	query := request.URL.Query()
	session, err := h.logins.CompleteLogin(request.Context(), authentication.LoginInput{
		Code: query.Get("code"), State: query.Get("state"), LoginCookie: cookie.Value,
		RequestID: resolveRequestID(request, h.ids), ClientAddress: readClientAddress(request),
	})
	if err != nil {
		writeLoginFailure(writer, err)
		return
	}
	http.SetCookie(writer, buildCookie(loginCookieName, "", loginCookiePath, -1))
	http.SetCookie(writer, buildCookie(sessionCookieName, session, "/", int(h.lifetime.Seconds())))
	http.Redirect(writer, request, "/", http.StatusSeeOther)
}

func (h *LoginHandler) Logout(writer http.ResponseWriter, request *http.Request) {
	session, err := h.openSession(request)
	if err != nil {
		http.SetCookie(writer, buildCookie(sessionCookieName, "", "/", -1))
		http.Redirect(writer, request, loginPath, http.StatusSeeOther)
		return
	}
	if !hasCSRFToken(writer, request, session.CSRFToken) {
		http.Error(writer, http.StatusText(http.StatusForbidden), http.StatusForbidden)
		return
	}
	if err := h.flow.RevokeSession(request.Context(), session); err != nil {
		writeFailure(writer, err)
		return
	}
	http.SetCookie(writer, buildCookie(sessionCookieName, "", "/", -1))
	http.Redirect(writer, request, h.resolveLogoutURL(session), http.StatusSeeOther)
}

func (h *LoginHandler) openSession(request *http.Request) (signin.Session, error) {
	cookie, err := request.Cookie(sessionCookieName)
	if err != nil {
		return signin.Session{}, errMissingSession
	}
	return h.flow.OpenSession(request.Context(), cookie.Value)
}

func (h *LoginHandler) resolveLogoutURL(session signin.Session) string {
	logoutURL, err := h.flow.BuildLogoutURL(session)
	if err != nil {
		return loginPath
	}
	return logoutURL
}

func hasCSRFToken(writer http.ResponseWriter, request *http.Request, expected string) bool {
	token := request.Header.Get(csrfHeaderName)
	if token == "" {
		request.Body = http.MaxBytesReader(writer, request.Body, maximumLogoutBody)
		token = request.PostFormValue(csrfFieldName)
	}
	return expected != "" && subtle.ConstantTimeCompare([]byte(token), []byte(expected)) == 1
}

func writeLoginFailure(writer http.ResponseWriter, err error) {
	status := http.StatusForbidden
	switch {
	case errors.Is(err, signin.ErrInvalidLogin):
		status = http.StatusBadRequest
	case resolveStatus(err) == http.StatusServiceUnavailable:
		status = http.StatusServiceUnavailable
	}
	http.Error(writer, http.StatusText(status), status)
}

func buildCookie(name, value, path string, lifetime int) *http.Cookie {
	return &http.Cookie{Name: name, Value: value, Path: path, MaxAge: lifetime, Secure: true, HttpOnly: true, SameSite: http.SameSiteLaxMode}
}
