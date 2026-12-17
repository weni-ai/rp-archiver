package archives

import (
	"context"
	"crypto/md5"
	"encoding/hex"
	"os"
	"path/filepath"
	"testing"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/aws/request"
	"github.com/aws/aws-sdk-go/service/s3"
	"github.com/aws/aws-sdk-go/service/s3/s3iface"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type capturingPutS3 struct {
	s3iface.S3API
	puts []*s3.PutObjectInput
}

func (c *capturingPutS3) PutObjectWithContext(ctx aws.Context, input *s3.PutObjectInput, opts ...request.Option) (*s3.PutObjectOutput, error) {
	copied := *input
	c.puts = append(c.puts, &copied)
	return &s3.PutObjectOutput{}, nil
}

func TestUploadToS3OmitsACL(t *testing.T) {
	body := []byte("archive-body")
	path := filepath.Join(t.TempDir(), "archive.jsonl.gz")
	require.NoError(t, os.WriteFile(path, body, 0o600))
	sum := md5.Sum(body)

	archive := &Archive{
		ArchiveFile: path,
		Size:        int64(len(body)),
		Hash:        hex.EncodeToString(sum[:]),
	}
	fake := &capturingPutS3{}
	err := UploadToS3(context.Background(), fake, "weni-production-flows", "/archives/org/day.jsonl.gz", archive)
	require.NoError(t, err)
	require.Len(t, fake.puts, 1)
	got := fake.puts[0]
	assert.Nil(t, got.ACL)
	assert.Equal(t, "weni-production-flows", aws.StringValue(got.Bucket))
	assert.Equal(t, "/archives/org/day.jsonl.gz", aws.StringValue(got.Key))
	assert.Equal(t, "application/json", aws.StringValue(got.ContentType))
	assert.Equal(t, "gzip", aws.StringValue(got.ContentEncoding))
	assert.NotEmpty(t, archive.URL)
}
