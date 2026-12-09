/*
 * Copyright 2019 InfAI (CC SES)
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package security

import (
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/SENERGY-Platform/platform-connector-lib/model"
	"github.com/SENERGY-Platform/platform-connector-lib/statistics"
	"github.com/SENERGY-Platform/service-commons/pkg/cache"
	"github.com/SENERGY-Platform/service-commons/pkg/cache/memcached"
	scjwt "github.com/SENERGY-Platform/service-commons/pkg/jwt"
	"github.com/google/uuid"
)

var ErrBadLogin = errors.New("bad login")

// Option configures optional parts of Security without changing the signature of New.
type Option func(*Security) error

// WithJWTGrant enables the JWT authorization grant (RFC 7523) for ExchangeUserToken and GetCachedUserToken.
// pemKeys holds the EC P-256 assertion keys as PEM. Keycloak verifies the assertions against the public keys stored at its identity provider.
// With empty pemKeys the option does nothing and the legacy token exchange stays in use.
func WithJWTGrant(pemKeys string) Option {
	return func(this *Security) error {
		if strings.TrimSpace(pemKeys) == "" {
			return nil
		}
		keys, err := scjwt.LoadAssertionKeys(pemKeys)
		if err != nil {
			return fmt.Errorf("unable to load assertion keys: %w", err)
		}
		this.jwtGrant = scjwt.NewJWTGrantTokenSource(this.authEndpoint, this.authClientId, this.authClientSecret, keys)
		return nil
	}
}

func New(authEndpoint string, authClientId string, authClientSecret string, jwtIssuer string, jwtPrivateKey string, jwtExpiration int64, authExpirationTimeBuffer float64, tokenCacheExpiration int32, cacheUrls []string, cacheMaxIdleConns int, cacheTimeout time.Duration, logger *slog.Logger, options ...Option) (security *Security, err error) {
	security = &Security{
		authEndpoint:             authEndpoint,
		authClientSecret:         authClientSecret,
		authClientId:             authClientId,
		jwtIssuer:                jwtIssuer,
		jwtPrivateKey:            jwtPrivateKey,
		authExpirationTimeBuffer: authExpirationTimeBuffer,
		jwtExpiration:            jwtExpiration,
		tokenCacheExpiration:     tokenCacheExpiration,
		logger:                   logger,
	}
	for _, option := range options {
		if err = option(security); err != nil {
			return nil, err
		}
	}
	if tokenCacheExpiration != 0 && len(cacheUrls) > 0 {
		security.cache, err = cache.New(cache.Config{
			L2Provider: memcached.NewProvider(cacheMaxIdleConns, cacheTimeout, cacheUrls...),
			ReadCacheHook: func(duration time.Duration) {
				statistics.CacheRead(duration)
			},
			CacheMissHook: func() {
				statistics.CacheMiss()
			},
		})
		if err != nil {
			return security, err
		}
	}
	return security, nil
}

type Security struct {
	authEndpoint             string
	jwtIssuer                string
	jwtExpiration            int64
	jwtPrivateKey            string
	authExpirationTimeBuffer float64
	authClientId             string
	authClientSecret         string
	openid                   *OpenidToken
	mux                      sync.Mutex

	cache                *cache.Cache
	tokenCacheExpiration int32
	logger               *slog.Logger

	jwtGrant *scjwt.JWTGrantTokenSource // nil without assertion keys: legacy token exchange
}

// jwtGrantToken returns the user token from the shared token source, which caches it until shortly before expiry.
func (this *Security) jwtGrantToken(subject string) (token JwtToken, err error) {
	userid, err := this.jwtGrantUserId(subject)
	if err != nil {
		return token, err
	}
	t, err := this.jwtGrant.Token(userid)
	if errors.Is(err, scjwt.ErrJWTGrantRejected) {
		return token, fmt.Errorf("%w: %w", ErrBadLogin, err)
	}
	if err != nil {
		return token, err
	}
	return JwtToken(t.Jwt()), nil
}

// jwtGrantUserId returns the user id the grant needs as sub. The grant finds users by id only, while certificate
// logins name the user by the username of the certificate, which the legacy token exchange accepted as well.
// A subject that is no user id (Keycloak user ids are UUIDs in canonical form) is therefore looked up as username.
func (this *Security) jwtGrantUserId(subject string) (string, error) {
	if len(subject) == 36 && uuid.Validate(subject) == nil {
		return strings.ToLower(subject), nil
	}
	username := strings.ToLower(subject) // Keycloak stores usernames in lower case
	return cache.Use(this.cache, "userid."+username, func() (string, error) {
		return this.GetUserId(username)
	}, func(userid string) error {
		if userid == "" {
			return errors.New("missing user id")
		}
		return nil
	}, time.Duration(this.tokenCacheExpiration)*time.Second)
}

func (this *Security) ResetAccess() {
	this.mux.Lock()
	defer this.mux.Unlock()
	if this.openid != nil {
		this.logger.Debug("reset openid token", "expires_in", this.openid.ExpiresIn, "request_time", this.openid.RequestTime)
	}
	this.openid = nil
}

func (this *Security) Access() (token JwtToken, err error) {
	this.mux.Lock()
	defer this.mux.Unlock()
	if this.openid == nil {
		this.openid = &OpenidToken{}
	}
	duration := time.Now().Sub(this.openid.RequestTime).Seconds()

	if this.openid.AccessToken != "" && this.openid.ExpiresIn > duration+this.authExpirationTimeBuffer {
		token = JwtToken("Bearer " + this.openid.AccessToken)
		return
	}

	if this.openid.RefreshToken != "" && this.openid.RefreshExpiresIn > duration+this.authExpirationTimeBuffer {
		this.logger.Debug("refresh token", "expires-in", this.openid.RefreshExpiresIn, "duration", duration)
		openid, err := RefreshOpenidToken(this.authEndpoint, this.authClientId, this.authClientSecret, *this.openid, model.RemoteInfo{})
		if err != nil {
			this.logger.Warn("unable to refresh token", "error", err)
		} else {
			this.openid = &openid
			token = JwtToken("Bearer " + this.openid.AccessToken)
			return token, err
		}
	}

	this.logger.Debug("get new access token")
	openid, err := GetOpenidToken(this.authEndpoint, this.authClientId, this.authClientSecret, model.RemoteInfo{})
	this.openid = &openid
	if err != nil {
		this.logger.Error("unable to get new access token", "error", err)
		this.openid = &OpenidToken{}
	}
	token = JwtToken("Bearer " + this.openid.AccessToken)
	return
}
