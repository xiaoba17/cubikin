package localapi

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
)

func NewClient(socket string) Client {
	transport := &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "unix", socket)
	}}
	return Client{&http.Client{Transport: transport}}
}

type Client struct{ *http.Client }

func (c Client) Request(ctx context.Context, method, path string, input, output any) error {
	var body bytes.Buffer
	if input != nil {
		if err := json.NewEncoder(&body).Encode(input); err != nil {
			return err
		}
	}
	req, err := http.NewRequestWithContext(ctx, method, "http://localhost"+path, &body)
	if err != nil {
		return err
	}
	if input != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	dec := json.NewDecoder(resp.Body)
	if resp.StatusCode/100 != 2 {
		var failure struct{ Error string }
		if dec.Decode(&failure) == nil && failure.Error != "" {
			return errors.New(failure.Error)
		}
		return errors.New(resp.Status)
	}
	if output != nil {
		return dec.Decode(output)
	}
	return nil
}
