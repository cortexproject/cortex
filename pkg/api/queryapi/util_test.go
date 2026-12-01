package queryapi

import (
	"errors"
	"net/http"
	"testing"
	"time"

	pkgerrors "github.com/pkg/errors"
	"github.com/stretchr/testify/require"
	"github.com/weaveworks/common/httpgrpc"
)

func Test_Convert(t *testing.T) {
	time := time.Now().UnixMilli()

	require.Equal(t, time, convertMsToTime(time).UnixMilli())
	require.Equal(t, time, convertMsToDuration(time).Milliseconds())
}

func Test_DecorateWithParamName(t *testing.T) {
	badRequest := httpgrpc.Errorf(http.StatusBadRequest, "cannot parse %q to a valid timestamp", "invalid")

	for name, tc := range map[string]struct {
		err          error
		expectedCode int32
		expectedMsg  string
	}{
		"httpgrpc error": {
			err:          badRequest,
			expectedCode: http.StatusBadRequest,
			expectedMsg:  `invalid parameter "time"; cannot parse "invalid" to a valid timestamp`,
		},
		"wrapped httpgrpc error": {
			err:          pkgerrors.Wrapf(badRequest, "Invalid time value for '%s'", "time"),
			expectedCode: http.StatusBadRequest,
			expectedMsg:  `invalid parameter "time"; Invalid time value for 'time': rpc error: code = Code(400) desc = cannot parse "invalid" to a valid timestamp`,
		},
		"plain error": {
			err:         errors.New("something went wrong"),
			expectedMsg: `invalid parameter "time"; something went wrong`,
		},
	} {
		t.Run(name, func(t *testing.T) {
			err := DecorateWithParamName(tc.err, "time")

			resp, ok := httpgrpc.HTTPResponseFromError(err)
			if tc.expectedCode == 0 {
				require.False(t, ok)
				require.EqualError(t, err, tc.expectedMsg)
				return
			}
			require.True(t, ok)
			require.Equal(t, tc.expectedCode, resp.Code)
			require.Equal(t, tc.expectedMsg, string(resp.Body))
		})
	}
}
