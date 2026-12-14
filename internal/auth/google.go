package auth

import (
	"cmp"
	"context"
	"crypto/subtle"
	"fmt"
	"net/http"
	"time"

	"github.com/coreos/go-oidc/v3/oidc"
	"golang.org/x/oauth2"
)

const (
	GoogleIssuer      = "https://accounts.google.com"
	googleHTTPTimeout = 10 * time.Second
)

type GoogleOIDCConfig struct {
	Issuer       string
	ClientID     string
	ClientSecret string
	RedirectURL  string
	HTTPClient   *http.Client
}

type GoogleOIDC struct {
	oauth    *oauth2.Config
	verifier *oidc.IDTokenVerifier
	client   *http.Client
}

type googleProfile struct {
	Subject string
	Email   string
	Name    string
	Picture string
}

func NewGoogleOIDC(ctx context.Context, cfg GoogleOIDCConfig) (*GoogleOIDC, error) {
	client := cfg.HTTPClient
	if client == nil {
		client = &http.Client{Timeout: googleHTTPTimeout}
	}
	provider, err := oidc.NewProvider(oidc.ClientContext(ctx, client), cmp.Or(cfg.Issuer, GoogleIssuer))
	if err != nil {
		return nil, fmt.Errorf("discover google openid configuration: %w", err)
	}
	return &GoogleOIDC{
		oauth: &oauth2.Config{
			ClientID:     cfg.ClientID,
			ClientSecret: cfg.ClientSecret,
			RedirectURL:  cfg.RedirectURL,
			Endpoint:     provider.Endpoint(),
			Scopes:       []string{oidc.ScopeOpenID, oidc.ScopeEmail, oidc.ScopeProfile},
		},
		verifier: provider.Verifier(&oidc.Config{ClientID: cfg.ClientID}),
		client:   client,
	}, nil
}

func (g *GoogleOIDC) authCodeURL(state, nonce, verifier string) string {
	return g.oauth.AuthCodeURL(state, oauth2.S256ChallengeOption(verifier), oidc.Nonce(nonce))
}

func (g *GoogleOIDC) exchange(ctx context.Context, code, verifier, nonce string) (googleProfile, error) {
	ctx = oidc.ClientContext(ctx, g.client)

	token, err := g.oauth.Exchange(ctx, code, oauth2.VerifierOption(verifier))
	if err != nil {
		return googleProfile{}, fmt.Errorf("%w: %w", errExchangeFailed, err)
	}
	raw, ok := token.Extra("id_token").(string)
	if !ok || raw == "" {
		return googleProfile{}, fmt.Errorf("%w: no id_token in token response", errInvalidIDToken)
	}
	idToken, err := g.verifier.Verify(ctx, raw)
	if err != nil {
		return googleProfile{}, fmt.Errorf("%w: %w", errInvalidIDToken, err)
	}
	if subtle.ConstantTimeCompare([]byte(idToken.Nonce), []byte(nonce)) != 1 {
		return googleProfile{}, fmt.Errorf("%w: nonce mismatch", errInvalidIDToken)
	}

	var claims struct {
		Email         string `json:"email"`
		EmailVerified bool   `json:"email_verified"`
		Name          string `json:"name"`
		Picture       string `json:"picture"`
	}
	if err := idToken.Claims(&claims); err != nil {
		return googleProfile{}, fmt.Errorf("%w: %w", errInvalidIDToken, err)
	}
	if claims.Email == "" || !claims.EmailVerified {
		return googleProfile{}, errEmailNotVerified
	}
	return googleProfile{
		Subject: idToken.Subject,
		Email:   claims.Email,
		Name:    claims.Name,
		Picture: claims.Picture,
	}, nil
}
