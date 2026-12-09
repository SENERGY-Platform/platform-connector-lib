package security

import (
	"errors"
	"time"

	"github.com/SENERGY-Platform/platform-connector-lib/model"
	"github.com/SENERGY-Platform/service-commons/pkg/cache"
)

func (this *Security) GetCachedUserToken(username string, remoteInfo model.RemoteInfo) (token JwtToken, err error) {
	if this.jwtGrant != nil {
		// the token source caches; the memcached cache is only used for the legacy token exchange
		return this.jwtGrantToken(username)
	}
	if this.cache == nil {
		token, err = this.ExchangeUserToken(username, remoteInfo)
		if err != nil && !errors.Is(err, ErrBadLogin) {
			this.logger.Error("unable to exchange user token", "error", err, "username", username)
			return
		}
		return token, err
	}
	return cache.Use(this.cache, "token."+username, func() (JwtToken, error) {
		return this.ExchangeUserToken(username, remoteInfo)
	}, func(token JwtToken) error {
		if token == "" || token == "Bearer " {
			return errors.New("missing token")
		}
		return nil
	}, time.Duration(this.tokenCacheExpiration)*time.Second)
}
