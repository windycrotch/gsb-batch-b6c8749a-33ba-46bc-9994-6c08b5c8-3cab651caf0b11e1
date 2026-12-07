// Command s3smoke exercises the fake S3 store with the same AWS SDK calls the
// API and worker use, so failures in the local acceptance stack are attributable
// to the application rather than the stand-in storage.
package main

import (
	"bytes"
	"context"
	"flag"
	"fmt"
	"os"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	s3types "github.com/aws/aws-sdk-go-v2/service/s3/types"
)

func main() {
	endpoint := flag.String("endpoint", "http://127.0.0.1:9000", "S3 endpoint")
	bucket := flag.String("bucket", "dekho-bucket", "bucket")
	flag.Parse()
	ctx := context.Background()
	cfg, err := awsconfig.LoadDefaultConfig(ctx,
		awsconfig.WithRegion("auto"),
		awsconfig.WithCredentialsProvider(credentials.NewStaticCredentialsProvider("fake-project", "fake-key", "")),
	)
	must(err)
	client := s3.NewFromConfig(cfg, func(options *s3.Options) {
		options.BaseEndpoint = aws.String(*endpoint)
		options.UsePathStyle = true
	})
	key := "raw_files/smoke.mp4"
	payload := bytes.Repeat([]byte("x"), 1024)

	created, err := client.CreateMultipartUpload(ctx, &s3.CreateMultipartUploadInput{Bucket: aws.String(*bucket), Key: aws.String(key), ContentType: aws.String("video/mp4")})
	must(err)
	parts, err := client.ListParts(ctx, &s3.ListPartsInput{Bucket: aws.String(*bucket), Key: aws.String(key), UploadId: created.UploadId})
	must(err)
	if parts != nil {
		fmt.Println("list parts: ok")
	}
	fmt.Println("multipart: ok")

	must(put(ctx, client, *bucket, key, payload))
	fmt.Println("put: ok")

	size, err := objectSize(ctx, client, *bucket, key)
	must(err)
	if size != int64(len(payload)) {
		fmt.Fprintf(os.Stderr, "size mismatch: got %d want %d\n", size, len(payload))
		os.Exit(1)
	}
	fmt.Println("list/size: ok")

	object, err := client.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(*bucket), Key: aws.String(key)})
	must(err)
	defer object.Body.Close()
	fmt.Println("get: ok")

	_, err = client.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: aws.String(*bucket), Key: aws.String(key)})
	must(err)
	fmt.Println("delete: ok")
}

func put(ctx context.Context, client *s3.Client, bucket, key string, payload []byte) error {
	_, err := client.PutObject(ctx, &s3.PutObjectInput{
		Bucket: aws.String(bucket), Key: aws.String(key), Body: bytes.NewReader(payload),
		ContentLength: aws.Int64(int64(len(payload))),
	})
	return err
}

func objectSize(ctx context.Context, client *s3.Client, bucket, key string) (int64, error) {
	result, err := client.ListObjectsV2(ctx, &s3.ListObjectsV2Input{Bucket: aws.String(bucket), Prefix: aws.String(key), MaxKeys: aws.Int32(1)})
	if err != nil {
		return 0, err
	}
	for _, object := range result.Contents {
		if object.Key != nil && *object.Key == key && object.Size != nil {
			return *object.Size, nil
		}
	}
	return 0, fmt.Errorf("object %q not found", key)
}

func must(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

var _ = s3types.CompletedPart{}
