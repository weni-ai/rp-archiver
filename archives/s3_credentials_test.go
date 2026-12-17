package archives

import (
	"testing"

	"github.com/sirupsen/logrus"
	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestS3Credentials(t *testing.T) {
	t.Run("both set uses static keys", func(t *testing.T) {
		config := NewConfig()
		config.AWSAccessKeyID = "AKIATEST"
		config.AWSSecretAccessKey = "secret-test"
		creds, mode, err := s3Credentials(config)
		require.NoError(t, err)
		assert.Equal(t, S3CredentialsStaticKeys, mode)
		require.NotNil(t, creds)
		got, err := creds.Get()
		require.NoError(t, err)
		assert.Equal(t, "AKIATEST", got.AccessKeyID)
		assert.Equal(t, "secret-test", got.SecretAccessKey)
	})

	t.Run("placeholders use default chain", func(t *testing.T) {
		config := NewConfig()
		creds, mode, err := s3Credentials(config)
		require.NoError(t, err)
		assert.Equal(t, S3CredentialsDefaultChain, mode)
		assert.Nil(t, creds)
		assert.Equal(t, defaultAWSAccessKeyID, config.AWSAccessKeyID)
		assert.Equal(t, defaultAWSSecretAccessKey, config.AWSSecretAccessKey)
	})

	t.Run("empty strings use default chain", func(t *testing.T) {
		config := NewConfig()
		config.AWSAccessKeyID = ""
		config.AWSSecretAccessKey = ""
		creds, mode, err := s3Credentials(config)
		require.NoError(t, err)
		assert.Equal(t, S3CredentialsDefaultChain, mode)
		assert.Nil(t, creds)
	})

	t.Run("only access key is partial", func(t *testing.T) {
		config := NewConfig()
		config.AWSAccessKeyID = "AKIATEST"
		config.AWSSecretAccessKey = ""
		creds, mode, err := s3Credentials(config)
		assert.ErrorIs(t, err, ErrPartialS3Credentials)
		assert.Empty(t, mode)
		assert.Nil(t, creds)
	})

	t.Run("only secret is partial", func(t *testing.T) {
		config := NewConfig()
		config.AWSAccessKeyID = ""
		config.AWSSecretAccessKey = "secret-test"
		_, _, err := s3Credentials(config)
		assert.ErrorIs(t, err, ErrPartialS3Credentials)
	})

	t.Run("placeholder access and real secret is partial", func(t *testing.T) {
		config := NewConfig()
		config.AWSSecretAccessKey = "secret-test"
		_, _, err := s3Credentials(config)
		assert.ErrorIs(t, err, ErrPartialS3Credentials)
	})
}

func TestS3SessionConfigOmitsEndpoint(t *testing.T) {
	config := NewConfig()
	config.AWSAccessKeyID = "AKIATEST"
	config.AWSSecretAccessKey = "secret-test"
	creds, _, err := s3Credentials(config)
	require.NoError(t, err)

	sessionCfg := s3SessionConfig("sa-east-1", creds)
	assert.Equal(t, "sa-east-1", *sessionCfg.Region)
	assert.Nil(t, sessionCfg.Endpoint)
	assert.Nil(t, sessionCfg.DisableSSL)
	assert.Nil(t, sessionCfg.S3ForcePathStyle)
	assert.NotNil(t, sessionCfg.Credentials)

	emptyCfg := s3SessionConfig("us-east-1", nil)
	assert.Nil(t, emptyCfg.Credentials)
	assert.Nil(t, emptyCfg.Endpoint)
}

func TestNewS3SessionDefaultChainEnablesSharedConfig(t *testing.T) {
	sess, err := newS3Session("sa-east-1", nil)
	require.NoError(t, err)
	require.NotNil(t, sess)
	assert.Equal(t, "sa-east-1", *sess.Config.Region)
	assert.Nil(t, sess.Config.Endpoint)
}

func TestNewS3SessionStaticKeepsExplicitCredentials(t *testing.T) {
	config := NewConfig()
	config.AWSAccessKeyID = "AKIATEST"
	config.AWSSecretAccessKey = "secret-test"
	creds, _, err := s3Credentials(config)
	require.NoError(t, err)

	sess, err := newS3Session("us-east-1", creds)
	require.NoError(t, err)
	got, err := sess.Config.Credentials.Get()
	require.NoError(t, err)
	assert.Equal(t, "AKIATEST", got.AccessKeyID)
}

func TestNewS3ClientPartialCredentials(t *testing.T) {
	config := NewConfig()
	config.AWSAccessKeyID = "AKIATEST"
	config.AWSSecretAccessKey = ""
	client, err := NewS3Client(config)
	assert.ErrorIs(t, err, ErrPartialS3Credentials)
	assert.Nil(t, client)
}

func TestNewCallRecordingsS3ClientPartialCredentials(t *testing.T) {
	config := recordingConfig()
	config.AWSAccessKeyID = "AKIATEST"
	config.AWSSecretAccessKey = ""
	client, err := NewCallRecordingsS3Client(config)
	assert.ErrorIs(t, err, ErrPartialS3Credentials)
	assert.Nil(t, client)
}

func TestNewCallRecordingsS3ClientLogsDefaultChainWithoutSecrets(t *testing.T) {
	config := recordingConfig()
	config.S3Endpoint = "https://s3.example.test"

	oldLevel, oldHooks := logrus.GetLevel(), logrus.StandardLogger().Hooks
	defer func() {
		logrus.SetLevel(oldLevel)
		logrus.StandardLogger().Hooks = oldHooks
	}()
	logrus.SetLevel(logrus.InfoLevel)
	logrus.StandardLogger().Hooks = make(logrus.LevelHooks)
	hook := test.NewGlobal()

	client, err := NewCallRecordingsS3Client(config)
	require.NoError(t, err)
	require.NotNil(t, client)

	found := false
	for _, entry := range hook.AllEntries() {
		if entry.Data["s3_credentials"] == S3CredentialsDefaultChain {
			found = true
		}
		line := entry.Message
		assert.NotContains(t, line, defaultAWSSecretAccessKey)
		assert.NotContains(t, line, defaultAWSAccessKeyID)
		assert.NotContains(t, line, "Authorization")
		for _, v := range entry.Data {
			s, ok := v.(string)
			if ok {
				assert.NotContains(t, s, defaultAWSSecretAccessKey)
			}
		}
	}
	assert.True(t, found)
}

func TestNewCallRecordingsS3ClientStaticLogsMode(t *testing.T) {
	config := recordingConfig()
	config.AWSAccessKeyID = "AKIATEST"
	config.AWSSecretAccessKey = "secret-test"

	oldLevel, oldHooks := logrus.GetLevel(), logrus.StandardLogger().Hooks
	defer func() {
		logrus.SetLevel(oldLevel)
		logrus.StandardLogger().Hooks = oldHooks
	}()
	logrus.SetLevel(logrus.InfoLevel)
	logrus.StandardLogger().Hooks = make(logrus.LevelHooks)
	hook := test.NewGlobal()

	_, err := NewCallRecordingsS3Client(config)
	require.NoError(t, err)

	found := false
	for _, entry := range hook.AllEntries() {
		if entry.Data["s3_credentials"] == S3CredentialsStaticKeys {
			found = true
		}
		assert.NotContains(t, entry.Message, "secret-test")
		for _, v := range entry.Data {
			s, ok := v.(string)
			if ok {
				assert.NotContains(t, s, "secret-test")
			}
		}
	}
	assert.True(t, found)
}
