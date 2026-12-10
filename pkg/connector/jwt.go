// SPDX-FileCopyrightText: 2026 LeadToDeed Ltd
//
// SPDX-License-Identifier: Apache-2.0

package connector

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"time"
)

// signTenantJWT is the platform's tenant token: HS256 with the tenant's
// shared secret, aud naming the tenant, sub the person it stands for. The
// inbox reads the tenant from aud alone, and signs sends with sub.
func signTenantJWT(secret, audience, sub, email string, ttl time.Duration) string {
	enc := base64.RawURLEncoding
	now := time.Now()
	claims := map[string]any{"aud": audience, "sub": sub, "iat": now.Unix(), "exp": now.Add(ttl).Unix()}
	if email != "" {
		claims["email"] = email
	}
	header, _ := json.Marshal(map[string]string{"alg": "HS256", "typ": "JWT"})
	payload, _ := json.Marshal(claims)
	unsigned := enc.EncodeToString(header) + "." + enc.EncodeToString(payload)
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(unsigned))
	return unsigned + "." + enc.EncodeToString(mac.Sum(nil))
}
