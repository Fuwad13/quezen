package auth

import "errors"

var (
	ErrUnauthenticated = errors.New("unauthenticated")
	ErrTokenExpired    = errors.New("access token expired")
	ErrRefreshInvalid  = errors.New("refresh token invalid")
	ErrAccountDisabled = errors.New("account disabled")
)

type signInError string

func (e signInError) Error() string { return string(e) }

const (
	errAccessDenied     signInError = "access_denied"
	errProviderError    signInError = "provider_error"
	errInvalidState     signInError = "invalid_state"
	errInvalidRequest   signInError = "invalid_request"
	errExchangeFailed   signInError = "exchange_failed"
	errInvalidIDToken   signInError = "invalid_id_token"
	errEmailNotVerified signInError = "email_not_verified"
	errSignInDisabled   signInError = "account_disabled"
	errAccountConflict  signInError = "account_conflict"
	errSignUpLimited    signInError = "rate_limited"
	errInvalidHandoff   signInError = "invalid_handoff"
	errSignInInternal   signInError = "internal_error"
)

func signInErrorCode(err error) signInError {
	var e signInError
	if errors.As(err, &e) {
		return e
	}
	return errSignInInternal
}
