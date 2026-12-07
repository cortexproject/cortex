package alertmanager

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/go-kit/log"
	"github.com/gorilla/mux"
	"github.com/pkg/errors"
	"github.com/prometheus/alertmanager/config"
	"github.com/prometheus/alertmanager/notify/webhook"
	"github.com/prometheus/client_golang/prometheus"
	commoncfg "github.com/prometheus/common/config"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/thanos-io/objstore"
	"github.com/weaveworks/common/user"
	"gopkg.in/yaml.v2"

	"github.com/cortexproject/cortex/pkg/alertmanager/alertspb"
	"github.com/cortexproject/cortex/pkg/alertmanager/alertstore"
	"github.com/cortexproject/cortex/pkg/alertmanager/alertstore/bucketclient"
	util_api "github.com/cortexproject/cortex/pkg/util/api"
	"github.com/cortexproject/cortex/pkg/util/concurrency"
	"github.com/cortexproject/cortex/pkg/util/flagext"
	util_log "github.com/cortexproject/cortex/pkg/util/log"
	"github.com/cortexproject/cortex/pkg/util/services"
	"github.com/cortexproject/cortex/pkg/util/users"
)

func TestAMConfigValidationAPI(t *testing.T) {
	testCases := []struct {
		name            string
		cfg             string
		maxConfigSize   int
		maxTemplates    int
		maxTemplateSize int

		response string
		err      error
	}{
		{
			name: "Should return error if the alertmanager config contains no receivers",
			cfg: `
alertmanager_config: |
  route:
    receiver: 'default-receiver'
    group_wait: 30s
    group_interval: 5m
    repeat_interval: 4h
    group_by: [cluster, alertname]
`,
			err: fmt.Errorf("error validating Alertmanager config: undefined receiver \"default-receiver\" used in route"),
		},
		{
			name: "Should pass if the alertmanager config is valid",
			cfg: `
alertmanager_config: |
  route:
    receiver: 'default-receiver'
    group_wait: 30s
    group_interval: 5m
    repeat_interval: 4h
    group_by: [cluster, alertname]
  receivers:
    - name: default-receiver
`,
		},
		{
			name: "Should return error if the config is empty due to wrong indentation",
			cfg: `
alertmanager_config: |
route:
  receiver: 'default-receiver'
  group_wait: 30s
  group_interval: 5m
  repeat_interval: 4h
  group_by: [cluster, alertname]
receivers:
  - name: default-receiver
template_files:
  "good.tpl": "good-templ"
  "not/very/good.tpl": "bad-template"
`,
			err: fmt.Errorf("error validating Alertmanager config: configuration provided is empty, if you'd like to remove your configuration please use the delete configuration endpoint"),
		},
		{
			name: "Should return error if the alertmanager config is empty due to wrong key",
			cfg: `
XWRONGalertmanager_config: |
  route:
    receiver: 'default-receiver'
    group_wait: 30s
    group_interval: 5m
    repeat_interval: 4h
    group_by: [cluster, alertname]
  receivers:
    - name: default-receiver
template_files:
  "good.tpl": "good-templ"
`,
			err: fmt.Errorf("error validating Alertmanager config: configuration provided is empty, if you'd like to remove your configuration please use the delete configuration endpoint"),
		},
		{
			name: "Should return error if the external template file name contains an absolute path",
			cfg: `
alertmanager_config: |
  route:
    receiver: 'default-receiver'
    group_wait: 30s
    group_interval: 5m
    repeat_interval: 4h
    group_by: [cluster, alertname]
  receivers:
    - name: default-receiver
template_files:
  "/absolute/filepath": "a simple template"
`,
			err: fmt.Errorf(`error validating Alertmanager config: invalid template name "/absolute/filepath": the template name cannot contain any path`),
		},
		{
			name: "Should return error if the external template file name contains a relative path",
			cfg: `
alertmanager_config: |
  route:
    receiver: 'default-receiver'
    group_wait: 30s
    group_interval: 5m
    repeat_interval: 4h
    group_by: [cluster, alertname]
  receivers:
    - name: default-receiver
template_files:
  "../filepath": "a simple template"
`,
			err: fmt.Errorf(`error validating Alertmanager config: invalid template name "../filepath": the template name cannot contain any path`),
		},
		{
			name: "Should return error if the external template file name is not a valid filename",
			cfg: `
alertmanager_config: |
  route:
    receiver: 'default-receiver'
    group_wait: 30s
    group_interval: 5m
    repeat_interval: 4h
    group_by: [cluster, alertname]
  receivers:
    - name: default-receiver
template_files:
  "good.tpl": "good-templ"
  ".": "bad-template"
`,
			err: fmt.Errorf("error validating Alertmanager config: unable to store template file '.'"),
		},
		{
			name: "Should return error if the referenced template contains the root /",
			cfg: `
alertmanager_config: |
  route:
    receiver: 'default-receiver'
    group_wait: 30s
    group_interval: 5m
    repeat_interval: 4h
    group_by: [cluster, alertname]
  receivers:
    - name: default-receiver
  templates:
    - "/"
`,
			err: fmt.Errorf(`error validating Alertmanager config: invalid template name "/": the template name cannot contain any path`),
		},
		{
			name: "Should return error if the referenced template contains the root with repeated separators ///",
			cfg: `
alertmanager_config: |
  route:
    receiver: 'default-receiver'
    group_wait: 30s
    group_interval: 5m
    repeat_interval: 4h
    group_by: [cluster, alertname]
  receivers:
    - name: default-receiver
  templates:
    - "///"
`,
			err: fmt.Errorf(`error validating Alertmanager config: invalid template name "///": the template name cannot contain any path`),
		},
		{
			name: "Should return error if the referenced template contains an absolute path",
			cfg: `
alertmanager_config: |
  route:
    receiver: 'default-receiver'
    group_wait: 30s
    group_interval: 5m
    repeat_interval: 4h
    group_by: [cluster, alertname]
  receivers:
    - name: default-receiver
  templates:
    - "/absolute/filepath"
`,
			err: fmt.Errorf(`error validating Alertmanager config: invalid template name "/absolute/filepath": the template name cannot contain any path`),
		},
		{
			name: "Should return error if the referenced template contains a relative path",
			cfg: `
alertmanager_config: |
  route:
    receiver: 'default-receiver'
    group_wait: 30s
    group_interval: 5m
    repeat_interval: 4h
    group_by: [cluster, alertname]
  receivers:
    - name: default-receiver
  templates:
    - "../filepath"
`,
			err: fmt.Errorf(`error validating Alertmanager config: invalid template name "../filepath": the template name cannot contain any path`),
		},
		{
			name: "Should pass if the referenced template is valid filename",
			cfg: `
alertmanager_config: |
  route:
    receiver: 'default-receiver'
    group_wait: 30s
    group_interval: 5m
    repeat_interval: 4h
    group_by: [cluster, alertname]
  receivers:
    - name: default-receiver
  templates:
    - "something.tmpl"
`,
		},
		{
			name: "Should return error if global HTTP username_file is set",
			cfg: `
alertmanager_config: |
  global:
    http_config:
      basic_auth:
        username_file: /secrets

  route:
    receiver: 'default-receiver'
  receivers:
    - name: default-receiver
`,
			err: errors.Wrap(errUsernameFileNotAllowed, "error validating Alertmanager config"),
		},
		{
			name: "Should return error if global HTTP password_file is set",
			cfg: `
alertmanager_config: |
  global:
    http_config:
      basic_auth:
        password_file: /secrets

  route:
    receiver: 'default-receiver'
  receivers:
    - name: default-receiver
`,
			err: errors.Wrap(errPasswordFileNotAllowed, "error validating Alertmanager config"),
		},
		{
			name: "Should return error if global HTTP bearer_token_file is set",
			cfg: `
alertmanager_config: |
  global:
    http_config:
      bearer_token_file: /secrets

  route:
    receiver: 'default-receiver'
  receivers:
    - name: default-receiver
`,
			err: errors.Wrap(errBearerTokenAndCredentialsFileNotAllowed, "error validating Alertmanager config"),
		},
		{
			name: "Should return error if global HTTP credentials_file is set",
			cfg: `
alertmanager_config: |
  global:
    http_config:
      authorization:
        credentials_file: /secrets

  route:
    receiver: 'default-receiver'
  receivers:
    - name: default-receiver
`,
			err: errors.Wrap(errBearerTokenAndCredentialsFileNotAllowed, "error validating Alertmanager config"),
		},
		{
			name: "Should return error if global OAuth2 client_certificate_key_file is set",
			cfg: `
alertmanager_config: |
  global:
    http_config:
      oauth2:
        client_id: test
        token_url: http://example.com
        client_certificate_key_file: /secrets

  route:
    receiver: 'default-receiver'
  receivers:
    - name: default-receiver
`,
			err: errors.Wrap(errOAuth2CertificateKeyFileNotAllowed, "error validating Alertmanager config"),
		},
		{
			name: "Should return error if global OAuth2 client_secret_file is set",
			cfg: `
alertmanager_config: |
  global:
    http_config:
      oauth2:
        client_id: test
        token_url: http://example.com
        client_secret_file: /secrets

  route:
    receiver: 'default-receiver'
  receivers:
    - name: default-receiver
`,
			err: errors.Wrap(errOAuth2SecretFileNotAllowed, "error validating Alertmanager config"),
		},
		{
			name: "Should return error if receiver's HTTP password_file is set",
			cfg: `
alertmanager_config: |
  receivers:
    - name: default-receiver
      webhook_configs:
        - url: http://localhost
          http_config:
            basic_auth:
              password_file: /secrets

  route:
    receiver: 'default-receiver'
`,
			err: errors.Wrap(errPasswordFileNotAllowed, "error validating Alertmanager config"),
		},
		{
			name: "Should return error if receiver's HTTP bearer_token_file is set",
			cfg: `
alertmanager_config: |
  receivers:
    - name: default-receiver
      webhook_configs:
        - url: http://localhost
          http_config:
            bearer_token_file: /secrets

  route:
    receiver: 'default-receiver'
`,
			err: errors.Wrap(errBearerTokenAndCredentialsFileNotAllowed, "error validating Alertmanager config"),
		},
		{
			name: "Should return error if receiver's HTTP credentials_file is set",
			cfg: `
alertmanager_config: |
  receivers:
    - name: default-receiver
      webhook_configs:
        - url: http://localhost
          http_config:
            authorization:
              credentials_file: /secrets

  route:
    receiver: 'default-receiver'
`,
			err: errors.Wrap(errBearerTokenAndCredentialsFileNotAllowed, "error validating Alertmanager config"),
		},
		{
			name: "Should return error if receiver's OAuth2 client_certificate_key_file is set",
			cfg: `
alertmanager_config: |
  receivers:
    - name: default-receiver
      webhook_configs:
        - url: http://localhost
          http_config:
            oauth2:
              client_id: test
              token_url: http://example.com
              client_certificate_key_file: /secrets

  route:
    receiver: 'default-receiver'
`,
			err: errors.Wrap(errOAuth2CertificateKeyFileNotAllowed, "error validating Alertmanager config"),
		},
		{
			name: "Should return error if receiver's OAuth2 client_secret_file is set",
			cfg: `
alertmanager_config: |
  receivers:
    - name: default-receiver
      webhook_configs:
        - url: http://localhost
          http_config:
            oauth2:
              client_id: test
              token_url: http://example.com
              client_secret_file: /secrets

  route:
    receiver: 'default-receiver'
`,
			err: errors.Wrap(errOAuth2SecretFileNotAllowed, "error validating Alertmanager config"),
		},
		{
			name: "Should return error if receiver's TLS ca_file is set",
			cfg: `
alertmanager_config: |
  receivers:
    - name: default-receiver
      webhook_configs:
        - url: http://localhost
          http_config:
            tls_config:
              ca_file: /ca.crt

  route:
    receiver: 'default-receiver'
`,
			err: errors.Wrap(errTLSFileNotAllowed, "error validating Alertmanager config"),
		},
		{
			name: "Should return error if receiver's TLS cert_file and key_file are set",
			cfg: `
alertmanager_config: |
  receivers:
    - name: default-receiver
      webhook_configs:
        - url: http://localhost
          http_config:
            tls_config:
              cert_file: /cert.crt
              key_file: /key.key

  route:
    receiver: 'default-receiver'
`,
			err: errors.Wrap(errTLSFileNotAllowed, "error validating Alertmanager config"),
		},
		{
			name: "Should return error if receiver's http_headers files is set",
			cfg: `
alertmanager_config: |
  receivers:
    - name: default-receiver
      webhook_configs:
        - url: http://localhost
          http_config:
            http_headers:
              X-Canary:
                files:
                  - /var/run/secrets/kubernetes.io/serviceaccount/token

  route:
    receiver: 'default-receiver'
`,
			err: errors.Wrap(errHTTPHeadersFilesNotAllowed, "error validating Alertmanager config"),
		},
		{
			name: "Should return error if global http_headers files is set",
			cfg: `
alertmanager_config: |
  global:
    http_config:
      http_headers:
        X-Canary:
          files:
            - /secrets

  receivers:
    - name: default-receiver
      webhook_configs:
        - url: http://localhost

  route:
    receiver: 'default-receiver'
`,
			err: errors.Wrap(errHTTPHeadersFilesNotAllowed, "error validating Alertmanager config"),
		},
		{
			name: "Should pass if receiver's http_headers only uses values and secrets",
			cfg: `
alertmanager_config: |
  receivers:
    - name: default-receiver
      webhook_configs:
        - url: http://localhost
          http_config:
            http_headers:
              X-Canary:
                values:
                  - canary
              X-Token:
                secrets:
                  - sekret

  route:
    receiver: 'default-receiver'
`,
			err: nil,
		},
		{
			name: "Should return error if global opsgenie_api_key_file is set",
			cfg: `
alertmanager_config: |
  global:
    opsgenie_api_key_file: /secrets

  receivers:
    - name: default-receiver
      webhook_configs:
        - url: http://localhost

  route:
    receiver: 'default-receiver'
`,
			err: errors.Wrap(errOpsGenieAPIKeyFileNotAllowed, "error validating Alertmanager config"),
		},
		{
			name: "Should return error if global slack_api_url_file is set",
			cfg: `
alertmanager_config: |
  global:
    slack_api_url_file: /secrets

  receivers:
    - name: default-receiver
      webhook_configs:
        - url: http://localhost

  route:
    receiver: 'default-receiver'
`,
			err: errors.Wrap(errSlackAPIURLFileNotAllowed, "error validating Alertmanager config"),
		},
		{
			name: "Should return error if global slack_app_token_file is set",
			cfg: `
alertmanager_config: |
  global:
    slack_app_token_file: /secrets

  receivers:
    - name: default-receiver
      webhook_configs:
        - url: http://localhost

  route:
    receiver: 'default-receiver'
`,
			err: errors.Wrap(errSlackAppTokenFileNotAllowed, "error validating Alertmanager config"),
		},
		{
			name: "Should return error if global smtp_auth_password_file is set",
			cfg: `
alertmanager_config: |
  global:
    smtp_auth_password_file: /secrets

  receivers:
    - name: default-receiver
      webhook_configs:
        - url: http://localhost

  route:
    receiver: 'default-receiver'
`,
			err: errors.Wrap(errEmailAuthPasswordFileNotAllowed, "error validating Alertmanager config"),
		},
		{
			name: "Should return error if global smtp_auth_secret_file is set",
			cfg: `
alertmanager_config: |
  global:
    smtp_auth_secret_file: /secrets

  receivers:
    - name: default-receiver
      webhook_configs:
        - url: http://localhost

  route:
    receiver: 'default-receiver'
`,
			err: errors.Wrap(errEmailAuthSecretFileNotAllowed, "error validating Alertmanager config"),
		},
		{
			name: "Should return error if Slack api_url_file is set",
			cfg: `
alertmanager_config: |
  receivers:
    - name: default-receiver
      slack_configs:
        - api_url_file: /secrets

  route:
    receiver: 'default-receiver'
`,
			err: errors.Wrap(errSlackAPIURLFileNotAllowed, "error validating Alertmanager config"),
		},
		{
			name: "Should return error if Slack app_token_file is set",
			cfg: `
alertmanager_config: |
  receivers:
    - name: default-receiver
      slack_configs:
        - app_token_file: /secrets

  route:
    receiver: 'default-receiver'
`,
			err: errors.Wrap(errSlackAppTokenFileNotAllowed, "error validating Alertmanager config"),
		},
		{
			name: "Should return error if OpsGenie api_key_file is set",
			cfg: `
alertmanager_config: |
  receivers:
    - name: default-receiver
      opsgenie_configs:
        - api_key_file: /secrets

  route:
    receiver: 'default-receiver'
`,
			err: errors.Wrap(errOpsGenieAPIKeyFileNotAllowed, "error validating Alertmanager config"),
		},
		{
			name: "Should return error if global victorops_api_key_file is set",
			cfg: `
alertmanager_config: |
  global:
    victorops_api_key_file: /secret
  receivers:
    - name: default-receiver
      victorops_configs:
        - routing_key: test

  route:
    receiver: 'default-receiver'
`,
			err: errors.Wrap(errVictorOpsAPIKeyFileNotAllowed, "error validating Alertmanager config"),
		},
		{
			name: "Should return error if VictorOps api_key_file is set",
			cfg: `
alertmanager_config: |
  receivers:
    - name: default-receiver
      victorops_configs:
        - api_key_file: /secrets
          routing_key: test

  route:
    receiver: 'default-receiver'
`,
			err: errors.Wrap(errVictorOpsAPIKeyFileNotAllowed, "error validating Alertmanager config"),
		},
		{
			name: "should return error if template is wrong",
			cfg: `
alertmanager_config: |
  route:
    receiver: 'default-receiver'
    group_wait: 30s
    group_interval: 5m
    repeat_interval: 4h
    group_by: [cluster, alertname]
  receivers:
    - name: default-receiver
  templates:
    - "*.tmpl"
template_files:
  "test.tmpl": "{{ invalid Go template }}"
`,
			err: fmt.Errorf(`error validating Alertmanager config: template: test.tmpl:1: function "invalid" not defined`),
		},
		{
			name: "config too big",
			cfg: `
alertmanager_config: |
  route:
    receiver: 'default-receiver'
    group_wait: 30s
    group_interval: 5m
    repeat_interval: 4h
    group_by: [cluster, alertname]
  receivers:
    - name: default-receiver
`,
			maxConfigSize: 10,
			err:           fmt.Errorf(errConfigurationTooBig, 10),
		},
		{
			name: "config size OK",
			cfg: `
alertmanager_config: |
  route:
    receiver: 'default-receiver'
    group_wait: 30s
    group_interval: 5m
    repeat_interval: 4h
    group_by: [cluster, alertname]
  receivers:
    - name: default-receiver
`,
			maxConfigSize: 1000,
			err:           nil,
		},
		{
			name: "templates limit reached",
			cfg: `
alertmanager_config: |
  route:
    receiver: 'default-receiver'
  receivers:
    - name: default-receiver
template_files:
  "t1.tmpl": "Some template"
  "t2.tmpl": "Some template"
  "t3.tmpl": "Some template"
  "t4.tmpl": "Some template"
  "t5.tmpl": "Some template"
`,
			maxTemplates: 3,
			err:          errors.Wrap(fmt.Errorf(errTooManyTemplates, 5, 3), "error validating Alertmanager config"),
		},
		{
			name: "templates limit not reached",
			cfg: `
alertmanager_config: |
  route:
    receiver: 'default-receiver'
  receivers:
    - name: default-receiver
template_files:
  "t1.tmpl": "Some template"
  "t2.tmpl": "Some template"
  "t3.tmpl": "Some template"
  "t4.tmpl": "Some template"
  "t5.tmpl": "Some template"
`,
			maxTemplates: 10,
			err:          nil,
		},
		{
			name: "template size limit reached",
			cfg: `
alertmanager_config: |
  route:
    receiver: 'default-receiver'
  receivers:
    - name: default-receiver
template_files:
  "t1.tmpl": "Very big template"
`,
			maxTemplateSize: 5,
			err:             errors.Wrap(fmt.Errorf(errTemplateTooBig, "t1.tmpl", 17, 5), "error validating Alertmanager config"),
		},
		{
			name: "template size limit ok",
			cfg: `
alertmanager_config: |
  route:
    receiver: 'default-receiver'
  receivers:
    - name: default-receiver
template_files:
  "t1.tmpl": "Very big template"
`,
			maxTemplateSize: 20,
			err:             nil,
		},
		{
			name: "Should return error if PagerDuty routing_key_file is set",
			cfg: `
alertmanager_config: |
  receivers:
    - name: default-receiver
      pagerduty_configs:
        - routing_key_file: /secrets

  route:
    receiver: 'default-receiver'
`,
			err: errors.Wrap(errPagerDutyRoutingKeyFileNotAllowed, "error validating Alertmanager config"),
		},
		{
			name: "Should return error if PagerDuty service_key_file is set",
			cfg: `
alertmanager_config: |
  receivers:
    - name: default-receiver
      pagerduty_configs:
        - service_key_file: /secrets

  route:
    receiver: 'default-receiver'
`,
			err: errors.Wrap(errPagerDutyServiceKeyFileNotAllowed, "error validating Alertmanager config"),
		},
		{
			name: "Should return error if Webhook url_file is set",
			cfg: `
alertmanager_config: |
  receivers:
    - name: default-receiver
      webhook_configs:
        - url_file: /urlFile

  route:
    receiver: 'default-receiver'
`,
			err: errors.Wrap(errWebhookURLFileNotAllowed, "error validating Alertmanager config"),
		},
		{
			name: "Should return error if PushOver user_key_file is set",
			cfg: `
alertmanager_config: |
  receivers:
    - name: default-receiver
      pushover_configs:
        - user_key_file: /secrets
          token: 'token'

  route:
    receiver: 'default-receiver'
`,
			err: errors.Wrap(errPushOverUserKeyFileNotAllowed, "error validating Alertmanager config"),
		},
		{
			name: "Should return error if PushOver token_file is set",
			cfg: `
alertmanager_config: |
  receivers:
    - name: default-receiver
      pushover_configs:
        - token_file: /secrets
          user_key: 'pushover user'

  route:
    receiver: 'default-receiver'
`,
			err: errors.Wrap(errPushOverTokenFileNotAllowed, "error validating Alertmanager config"),
		},
		{
			name: "Should return error if global telegram_bot_token_file is set",
			cfg: `
alertmanager_config: |
  global:
    telegram_bot_token_file: /secret
  receivers:
    - name: default-receiver
      telegram_configs:
        - chat_id: 5
  route:
    receiver: 'default-receiver'
`,
			err: errors.Wrap(errTelegramBotTokenFileNotAllowed, "error validating Alertmanager config"),
		},
		{
			name: "Should return error if Telegram bot_token_file is set",
			cfg: `
alertmanager_config: |
  receivers:
    - name: default-receiver
      telegram_configs:
        - chat_id: 5
          bot_token_file: /secrets
  route:
    receiver: 'default-receiver'
`,
			err: errors.Wrap(errTelegramBotTokenFileNotAllowed, "error validating Alertmanager config"),
		},
		{
			name: "Should return error if Telegram chat_id_file is set",
			cfg: `
alertmanager_config: |
  receivers:
    - name: default-receiver
      telegram_configs:
        - bot_token: token
          chat_id_file: /secrets
  route:
    receiver: 'default-receiver'
`,
			err: errors.Wrap(errTelegramChatIdFileNotAllowed, "error validating Alertmanager config"),
		},
		{
			name: "Should return error if MSTeams webhook_url_file is set",
			cfg: `
alertmanager_config: |
  receivers:
    - name: default-receiver
      msteams_configs:
        - webhook_url_file: /urlFile
  route:
    receiver: 'default-receiver'
`,
			err: errors.Wrap(errMSTeamsWebhookUrlFileNotAllowed, "error validating Alertmanager config"),
		},
		{
			name: "Should return error if MSTeamsV2 webhook_url_file is set",
			cfg: `
alertmanager_config: |
  receivers:
    - name: default-receiver
      msteamsv2_configs:
        - webhook_url_file: /urlFile
  route:
    receiver: 'default-receiver'
`,
			err: errors.Wrap(errMSTeamsV2WebhookUrlFileNotAllowed, "error validating Alertmanager config"),
		},
		{
			name: "Should return error if RocketChat rocketchat_token_id_file is set",
			cfg: `
alertmanager_config: |
  global:
    rocketchat_token_id_file: /secret
  receivers:
    - name: default-receiver
      rocketchat_configs:
        - token: 'token'
  route:
    receiver: 'default-receiver'
`,
			err: errors.Wrap(errRocketChatTokenIdFileNotAllowed, "error validating Alertmanager config"),
		},
		{
			name: "Should return error if RocketChat token_id_file is set",
			cfg: `
alertmanager_config: |
  receivers:
    - name: default-receiver
      rocketchat_configs:
        - token_id_file: /tokenIdFile
          token: 'token'
  route:
    receiver: 'default-receiver'
`,
			err: errors.Wrap(errRocketChatTokenIdFileNotAllowed, "error validating Alertmanager config"),
		},
		{
			name: "Should return error if global rocketchat_token_file is set",
			cfg: `
alertmanager_config: |
  global:
    rocketchat_token_file: /secret
  receivers:
    - name: default-receiver
      rocketchat_configs:
        - token_id: 'tokenId'
  route:
    receiver: 'default-receiver'
`,
			err: errors.Wrap(errRocketChatTokenFileNotAllowed, "error validating Alertmanager config"),
		},
		{
			name: "Should return error if RocketChat token_file is set",
			cfg: `
alertmanager_config: |
  receivers:
    - name: default-receiver
      rocketchat_configs:
        - token_file: /tokenFile
          token_id: 'tokenId'
  route:
    receiver: 'default-receiver'
`,
			err: errors.Wrap(errRocketChatTokenFileNotAllowed, "error validating Alertmanager config"),
		},
		{
			name: "Should return error if Discord webhook_url_file is set",
			cfg: `
alertmanager_config: |
  receivers:
    - name: default-receiver
      discord_configs:
        - webhook_url_file: /urlFile
  route:
    receiver: 'default-receiver'
`,
			err: errors.Wrap(errDiscordWebhookUrlFileNotAllowed, "error validating Alertmanager config"),
		},
		{
			name: "Should return error if Email auth_password_file is set",
			cfg: `
alertmanager_config: |
  receivers:
    - name: default-receiver
      email_configs:
        - to: user@example.com
          from: admin@example.com
          smarthost: example.com:25
          auth_password_file: /passwordFile
  route:
    receiver: 'default-receiver'
`,
			err: errors.Wrap(errEmailAuthPasswordFileNotAllowed, "error validating Alertmanager config"),
		},
		{
			name: "Should return error if Email auth_secret_file is set",
			cfg: `
alertmanager_config: |
  receivers:
    - name: default-receiver
      email_configs:
        - to: user@example.com
          from: admin@example.com
          smarthost: example.com:25
          auth_secret_file: /secretFile
  route:
    receiver: 'default-receiver'
`,
			err: errors.Wrap(errEmailAuthSecretFileNotAllowed, "error validating Alertmanager config"),
		},
		{
			name: "Should return error if IncidentIO url_file is set",
			cfg: `
alertmanager_config: |
  receivers:
    - name: default-receiver
      incidentio_configs:
        - send_resolved: true
          url_file: /urlFile
          alert_source_token: 'alertSourceToken'
  route:
    receiver: 'default-receiver'
`,
			err: errors.Wrap(errIncidentIOURLFileNotAllowed, "error validating Alertmanager config"),
		},
		{
			name: "Should return error if IncidentIO alert_source_token_file is set",
			cfg: `
alertmanager_config: |
  receivers:
    - name: default-receiver
      incidentio_configs:
        - send_resolved: true
          url: https://example.com
          alert_source_token_file: /alertSourceTokenFile
  route:
    receiver: 'default-receiver'
`,
			err: errors.Wrap(errIncidentIOAlertSourceTokenFileNotAllowed, "error validating Alertmanager config"),
		},
		{
			name: "Should return error if Mattermost webhook_url_file is set",
			cfg: `
alertmanager_config: |
  receivers:
    - name: default-receiver
      mattermost_configs:
        - webhook_url_file: /secret
  route:
    receiver: 'default-receiver'
`,
			err: errors.Wrap(errMatterMostWebhookUrlFileNotAllowed, "error validating Alertmanager config"),
		}, {
			// No mattermost receiver here on purpose. When one is present, upstream copies
			// the global value into the receiver's webhook_url_file during unmarshal and the
			// per-receiver check already catches it. Without one, nothing propagated and the
			// global field went unvalidated.
			name: "Should return error if global mattermost_webhook_url_file is set without a Mattermost receiver",
			cfg: `
alertmanager_config: |
  global:
    mattermost_webhook_url_file: /secret
  receivers:
    - name: default-receiver
      webhook_configs:
        - url: http://localhost
  route:
    receiver: 'default-receiver'
`,
			err: errors.Wrap(errMatterMostWebhookUrlFileNotAllowed, "error validating Alertmanager config"),
		}, {
			name: "Should return error if global wechat_api_secret_file is set",
			cfg: `
alertmanager_config: |
  global:
    wechat_api_secret_file: /secret
  receivers:
    - name: default-receiver
      wechat_configs:
        - corp_id: id
  route:
    receiver: 'default-receiver'
`,
			err: errors.Wrap(errWeChatAPISecretFileNotAllowed, "error validating Alertmanager config"),
		},
		{
			name: "Should return error if WeChat api_secret_file is set",
			cfg: `
alertmanager_config: |
  receivers:
    - name: default-receiver
      wechat_configs:
        - corp_id: id
          api_secret_file: /secret
  route:
    receiver: 'default-receiver'
`,
			err: errors.Wrap(errWeChatAPISecretFileNotAllowed, "error validating Alertmanager config"),
		},
		{
			name: "Should pass with valid Jira config",
			cfg: `
alertmanager_config: |
  receivers:
    - name: default-receiver
      jira_configs:
        - api_url: http://jira.example.com
          project: TEST
          issue_type: Bug
  route:
    receiver: 'default-receiver'
`,
		},
		{
			name: "Should pass with valid SNS config",
			cfg: `
alertmanager_config: |
  receivers:
    - name: default-receiver
      sns_configs:
        - api_url: http://sns.example.com
          topic_arn: arn:aws:sns:us-east-1:123456789012:test
          sigv4:
            region: us-east-1
  route:
    receiver: 'default-receiver'
`,
		},
		{
			name: "Should pass with valid Webex config",
			cfg: `
alertmanager_config: |
  receivers:
    - name: default-receiver
      webex_configs:
        - api_url: http://webex.example.com
          room_id: test-room
          http_config:
            authorization:
              credentials: secret
  route:
    receiver: 'default-receiver'
`,
		},
	}

	limits := &mockAlertManagerLimits{}
	store, err := prepareInMemoryAlertStore()
	require.NoError(t, err)
	am := &MultitenantAlertmanager{
		store:  store,
		logger: util_log.Logger,
		limits: limits,
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			limits.maxConfigSize = tc.maxConfigSize
			limits.maxTemplatesCount = tc.maxTemplates
			limits.maxSizeOfTemplate = tc.maxTemplateSize

			req := httptest.NewRequest(http.MethodPost, "http://alertmanager/api/v1/alerts", bytes.NewReader([]byte(tc.cfg)))
			ctx := user.InjectOrgID(req.Context(), "testing")
			w := httptest.NewRecorder()
			am.SetUserConfig(w, req.WithContext(ctx))
			resp := w.Result()

			body, err := io.ReadAll(resp.Body)
			require.NoError(t, err)

			if tc.err == nil {
				require.Equal(t, http.StatusCreated, resp.StatusCode)
				require.Equal(t, "", string(body))
			} else {
				require.Equal(t, http.StatusBadRequest, resp.StatusCode)
				require.Equal(t, tc.err.Error()+"\n", string(body))
			}
		})
	}
}

func TestMultitenantAlertmanager_DeleteUserConfig(t *testing.T) {
	storage := objstore.NewInMemBucket()
	bkt := &alertstore.MockBucket{Bucket: storage}

	usersScannerConfig := users.UsersScannerConfig{Strategy: users.UserScanStrategyList}
	reg := prometheus.NewPedanticRegistry()
	alertStore, err := bucketclient.NewBucketAlertStore(bkt, usersScannerConfig, nil, log.NewNopLogger(), reg)
	require.NoError(t, err)

	am := &MultitenantAlertmanager{
		store:  alertStore,
		logger: util_log.Logger,
	}

	require.NoError(t, alertStore.SetAlertConfig(context.Background(), alertspb.AlertConfigDesc{
		User:      "test_user",
		RawConfig: "config",
	}))

	require.Equal(t, 1, len(storage.Objects()))

	req := httptest.NewRequest("POST", "/multitenant_alertmanager/delete_tenant_config", nil)
	// Missing user returns error 401. (DeleteUserConfig does this, but in practice, authentication middleware will do it first)
	{
		rec := httptest.NewRecorder()
		am.DeleteUserConfig(rec, req)
		require.Equal(t, http.StatusUnauthorized, rec.Code)
		require.Equal(t, 1, len(storage.Objects()))
	}

	// With user in the context.
	ctx := user.InjectOrgID(context.Background(), "test_user")
	req = req.WithContext(ctx)
	{
		rec := httptest.NewRecorder()
		am.DeleteUserConfig(rec, req)
		require.Equal(t, http.StatusOK, rec.Code)
		require.Equal(t, 0, len(storage.Objects()))
	}

	// Repeating the request still reports 200
	{
		rec := httptest.NewRecorder()
		am.DeleteUserConfig(rec, req)

		require.Equal(t, http.StatusOK, rec.Code)
		require.Equal(t, 0, len(storage.Objects()))
	}
}

func TestAMConfigListUserConfig(t *testing.T) {
	testCases := map[string]*UserConfig{
		"user1": {
			AlertmanagerConfig: `
global:
  resolve_timeout: 5m
route:
  receiver: route1
  group_by:
  - '...'
  continue: false
receivers:
- name: route1
  webhook_configs:
  - send_resolved: true
    http_config: {}
    url: http://alertmanager/api/notifications?orgId=1&rrid=7
    max_alerts: 0
`,
		},
		"user2": {
			AlertmanagerConfig: `
global:
  resolve_timeout: 5m
route:
  receiver: route1
  group_by:
  - '...'
  continue: false
receivers:
- name: route1
  webhook_configs:
  - send_resolved: true
    http_config: {}
    url: http://alertmanager/api/notifications?orgId=2&rrid=7
    max_alerts: 0
`,
		},
	}

	storage := objstore.NewInMemBucket()
	bkt := &alertstore.MockBucket{Bucket: storage}

	usersScannerConfig := users.UsersScannerConfig{Strategy: users.UserScanStrategyList}
	reg := prometheus.NewPedanticRegistry()
	alertStore, err := bucketclient.NewBucketAlertStore(bkt, usersScannerConfig, nil, log.NewNopLogger(), reg)
	require.NoError(t, err)

	for u, cfg := range testCases {
		err := alertStore.SetAlertConfig(context.Background(), alertspb.AlertConfigDesc{
			User:      u,
			RawConfig: cfg.AlertmanagerConfig,
		})
		require.NoError(t, err)
	}

	externalURL := flagext.URLValue{}
	err = externalURL.Set("http://localhost:8080/alertmanager")
	require.NoError(t, err)

	// Create the Multitenant Alertmanager.
	cfg := mockAlertmanagerConfig(t)
	am, err := createMultitenantAlertmanager(cfg, nil, nil, alertStore, nil, nil, log.NewNopLogger(), reg)
	require.NoError(t, err)
	require.NoError(t, services.StartAndAwaitRunning(context.Background(), am))
	defer services.StopAndAwaitTerminated(context.Background(), am) //nolint:errcheck

	err = am.loadAndSyncConfigs(context.Background(), reasonPeriodic)
	require.NoError(t, err)
	require.Len(t, am.alertmanagers, 2)

	router := mux.NewRouter()
	router.Path("/multitenant_alertmanager/configs").Methods(http.MethodGet).HandlerFunc(am.ListAllConfigs)
	req := httptest.NewRequest("GET", "https://localhost:8080/multitenant_alertmanager/configs", nil)
	w := httptest.NewRecorder()
	router.ServeHTTP(w, req)

	resp := w.Result()
	require.Equal(t, http.StatusOK, resp.StatusCode)
	require.Equal(t, "application/yaml", resp.Header.Get("Content-Type"))
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	old, err := yaml.Marshal(testCases)
	require.NoError(t, err)
	require.YAMLEq(t, string(old), string(body))
}

// listAllUsersAlertStore overrides ListAllUsers. Other methods panic if called.
type listAllUsersAlertStore struct {
	alertstore.AlertStore
	userIDs []string
	err     error
}

func (s *listAllUsersAlertStore) ListAllUsers(_ context.Context) ([]string, error) {
	return s.userIDs, s.err
}

func TestAMConfigListUserConfig_ClientCancellation(t *testing.T) {
	tests := map[string]struct {
		store          *listAllUsersAlertStore
		cancelRequest  bool
		expectedStatus int
		expectErrorLog bool
	}{
		"list users canceled by the client returns 499 without logging": {
			store:          &listAllUsersAlertStore{err: fmt.Errorf("unable to list users in alertmanager store bucket: %w", context.Canceled)},
			expectedStatus: util_api.StatusClientClosedRequest,
		},
		"list users failing for another reason returns 500 with error log": {
			store:          &listAllUsersAlertStore{err: errors.New("bucket unavailable")},
			expectedStatus: http.StatusInternalServerError,
			expectErrorLog: true,
		},
		"client canceling after the users are listed does not log": {
			store:          &listAllUsersAlertStore{userIDs: []string{"user-1", "user-2"}},
			cancelRequest:  true,
			expectedStatus: http.StatusOK,
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			logs := &concurrency.SyncBuffer{}
			am := &MultitenantAlertmanager{store: tc.store, logger: log.NewLogfmtLogger(logs)}

			req := httptest.NewRequest(http.MethodGet, "/multitenant_alertmanager/configs", nil)
			if tc.cancelRequest {
				ctx, cancel := context.WithCancel(req.Context())
				cancel()
				req = req.WithContext(ctx)
			}
			w := httptest.NewRecorder()
			am.ListAllConfigs(w, req)

			assert.Equal(t, tc.expectedStatus, w.Code)
			if tc.expectErrorLog {
				assert.Contains(t, logs.String(), "level=error")
			} else {
				assert.Empty(t, logs.String())
			}
		})
	}
}

func TestValidateAlertmanagerConfig(t *testing.T) {
	tests := map[string]struct {
		input    any
		expected error
	}{
		"*HTTPClientConfig": {
			input: &commoncfg.HTTPClientConfig{
				BasicAuth: &commoncfg.BasicAuth{
					UsernameFile: "/secrets",
				},
			},
			expected: errUsernameFileNotAllowed,
		},
		"HTTPClientConfig": {
			input: commoncfg.HTTPClientConfig{
				BasicAuth: &commoncfg.BasicAuth{
					PasswordFile: "/secrets",
				},
			},
			expected: errPasswordFileNotAllowed,
		},
		"*TLSConfig": {
			input: &commoncfg.TLSConfig{
				CertFile: "/cert",
			},
			expected: errTLSFileNotAllowed,
		},
		"TLSConfig": {
			input: commoncfg.TLSConfig{
				CertFile: "/cert",
			},
			expected: errTLSFileNotAllowed,
		},
		"struct containing *HTTPClientConfig as direct child": {
			input: config.GlobalConfig{
				HTTPConfig: &commoncfg.HTTPClientConfig{
					BasicAuth: &commoncfg.BasicAuth{
						PasswordFile: "/secrets",
					},
				},
			},
			expected: errPasswordFileNotAllowed,
		},
		"struct containing *HTTPClientConfig as nested child": {
			input: config.Config{
				Global: &config.GlobalConfig{
					HTTPConfig: &commoncfg.HTTPClientConfig{
						BasicAuth: &commoncfg.BasicAuth{
							PasswordFile: "/secrets",
						},
					},
				},
			},
			expected: errPasswordFileNotAllowed,
		},
		"struct containing *HTTPClientConfig as nested child within a slice": {
			input: config.Config{
				Receivers: []config.Receiver{{
					Name: "test",
					WebhookConfigs: []*webhook.WebhookConfig{{
						HTTPConfig: &commoncfg.HTTPClientConfig{
							BasicAuth: &commoncfg.BasicAuth{
								PasswordFile: "/secrets",
							},
						},
					}}},
				},
			},
			expected: errPasswordFileNotAllowed,
		},
		"map containing *HTTPClientConfig": {
			input: map[string]*commoncfg.HTTPClientConfig{
				"test": {
					BasicAuth: &commoncfg.BasicAuth{
						PasswordFile: "/secrets",
					},
				},
			},
			expected: errPasswordFileNotAllowed,
		},
		"map containing TLSConfig as nested child": {
			input: map[string][]config.EmailConfig{
				"test": {{
					TLSConfig: &commoncfg.TLSConfig{
						CAFile: "/file",
					},
				}},
			},
			expected: errTLSFileNotAllowed,
		},
		"*HTTPClientConfig with http_headers files": {
			input: &commoncfg.HTTPClientConfig{
				HTTPHeaders: &commoncfg.Headers{
					Headers: map[string]commoncfg.Header{
						"X-Canary": {Files: []string{"/secrets"}},
					},
				},
			},
			expected: errHTTPHeadersFilesNotAllowed,
		},
		"struct containing *HTTPClientConfig with http_headers files as direct child": {
			input: config.GlobalConfig{
				HTTPConfig: &commoncfg.HTTPClientConfig{
					HTTPHeaders: &commoncfg.Headers{
						Headers: map[string]commoncfg.Header{
							"X-Canary": {Files: []string{"/secrets"}},
						},
					},
				},
			},
			expected: errHTTPHeadersFilesNotAllowed,
		},
		"struct containing *HTTPClientConfig with http_headers files as nested child within a slice": {
			input: config.Config{
				Receivers: []config.Receiver{{
					Name: "test",
					WebhookConfigs: []*webhook.WebhookConfig{{
						HTTPConfig: &commoncfg.HTTPClientConfig{
							HTTPHeaders: &commoncfg.Headers{
								Headers: map[string]commoncfg.Header{
									"X-Canary": {Files: []string{"/secrets"}},
								},
							},
						},
					}}},
				},
			},
			expected: errHTTPHeadersFilesNotAllowed,
		},
		"*HTTPClientConfig with http_headers values only": {
			input: &commoncfg.HTTPClientConfig{
				HTTPHeaders: &commoncfg.Headers{
					Headers: map[string]commoncfg.Header{
						"X-Canary": {Values: []string{"value"}},
					},
				},
			},
			expected: nil,
		},
		"*HTTPClientConfig with http_headers secrets only": {
			input: &commoncfg.HTTPClientConfig{
				HTTPHeaders: &commoncfg.Headers{
					Headers: map[string]commoncfg.Header{
						"X-Canary": {Secrets: []commoncfg.Secret{"secret"}},
					},
				},
			},
			expected: nil,
		},
		"*HTTPClientConfig with http_headers empty files": {
			input: &commoncfg.HTTPClientConfig{
				HTTPHeaders: &commoncfg.Headers{
					Headers: map[string]commoncfg.Header{
						"X-Canary": {Values: []string{"value"}, Files: []string{}},
					},
				},
			},
			expected: nil,
		},
		"GlobalConfig with mattermost_webhook_url_file": {
			input: config.GlobalConfig{
				MattermostWebhookURLFile: "/secrets",
			},
			expected: errMatterMostWebhookUrlFileNotAllowed,
		},
	}

	for testName, testData := range tests {
		t.Run(testName, func(t *testing.T) {
			err := validateAlertmanagerConfig(testData.input)
			assert.ErrorIs(t, err, testData.expected)
		})
	}
}

func TestValidateAlertmanagerConfig_DoesNotPanicOnNilInterfaceValues(t *testing.T) {
	tests := map[string]any{
		"nil root interface":        any(nil),
		"map value nil interface":   map[string]any{"test": nil},
		"slice value nil interface": []any{nil},
	}

	for testName, input := range tests {
		t.Run(testName, func(t *testing.T) {
			require.NotPanics(t, func() {
				err := validateAlertmanagerConfig(input)
				assert.NoError(t, err)
			})
		})
	}
}

func TestValidateAlertmanagerConfig_PagerdutyDetailsNullValue(t *testing.T) {
	amCfg, err := config.Load(`
route:
  receiver: pd
receivers:
  - name: pd
    pagerduty_configs:
      - routing_key: "abc123"
        details:
          foo: null
`)
	require.NoError(t, err)

	require.NotPanics(t, func() {
		err = validateAlertmanagerConfig(amCfg)
	})
	assert.NoError(t, err)
}
