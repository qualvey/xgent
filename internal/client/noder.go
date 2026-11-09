package client

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"xray-agent/config"
	"xray-agent/internal/model"
)

type NoderClient struct {
	baseURL    string
	token      string
	httpClient *http.Client
}

func NewNoderClient(cfg *config.Config) *NoderClient {
	baseURL := strings.TrimRight(cfg.Noder.BaseURL, "/")
	return &NoderClient{
		baseURL: baseURL,
		token:   cfg.Noder.Token,
		httpClient: &http.Client{
			Timeout: cfg.HTTPTimeout(),
		},
	}
}

func (c *NoderClient) doRequest(ctx context.Context, method, path string, query url.Values, reqBody any, respData any) error {
	fullURL := c.baseURL + path
	if len(query) > 0 {
		fullURL += "?" + query.Encode()
	}

	var bodyReader io.Reader
	if reqBody != nil {
		data, err := json.Marshal(reqBody)
		if err != nil {
			return fmt.Errorf("failed to marshal request body: %w", err)
		}
		bodyReader = bytes.NewReader(data)
	}

	req, err := http.NewRequestWithContext(ctx, method, fullURL, bodyReader)
	if err != nil {
		return fmt.Errorf("failed to create http request: %w", err)
	}

	req.Header.Set("X-Agent-Token", c.token)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("http request %s %s failed: %w", method, path, err)
	}
	defer resp.Body.Close()

	bodyBytes, err := io.ReadAll(resp.Body)
	if err != nil {
		return fmt.Errorf("failed to read response body: %w", err)
	}

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		var errResp model.Response[any]
		if jsonErr := json.Unmarshal(bodyBytes, &errResp); jsonErr == nil && errResp.Message != "" {
			return fmt.Errorf("noder api error (status %d): %s (code: %d, err: %s)", resp.StatusCode, errResp.Message, errResp.Code, errResp.Error)
		}
		return fmt.Errorf("noder api error (status %d): %s", resp.StatusCode, string(bodyBytes))
	}

	if respData != nil {
		if err := json.Unmarshal(bodyBytes, respData); err != nil {
			return fmt.Errorf("failed to decode response json: %w", err)
		}
	}

	return nil
}

// 5.1 Heartbeat
func (c *NoderClient) Heartbeat(ctx context.Context, req *model.HeartbeatRequest) (*model.HeartbeatResponseData, error) {
	var resp model.Response[model.HeartbeatResponseData]
	err := c.doRequest(ctx, http.MethodPost, "/api/agent/v1/heartbeat", nil, req, &resp)
	if err != nil {
		return nil, err
	}
	if resp.Code != 0 {
		return nil, fmt.Errorf("heartbeat returned code %d: %s", resp.Code, resp.Message)
	}
	return &resp.Data, nil
}

// 5.2 Pull Deployments
func (c *NoderClient) GetDeployments(ctx context.Context, endpointID *int64, sinceRevision *string, limit int, cursor *string) (*model.DeploymentsResponseData, error) {
	q := make(url.Values)
	if endpointID != nil {
		q.Set("endpoint_id", strconv.FormatInt(*endpointID, 10))
	}
	if sinceRevision != nil && *sinceRevision != "" {
		q.Set("since_revision", *sinceRevision)
	}
	if limit > 0 {
		q.Set("limit", strconv.Itoa(limit))
	}
	if cursor != nil && *cursor != "" {
		q.Set("cursor", *cursor)
	}

	var resp model.Response[model.DeploymentsResponseData]
	err := c.doRequest(ctx, http.MethodGet, "/api/agent/v1/deployments", q, nil, &resp)
	if err != nil {
		return nil, err
	}
	if resp.Code != 0 {
		return nil, fmt.Errorf("deployments returned code %d: %s", resp.Code, resp.Message)
	}
	return &resp.Data, nil
}

// 5.3 Report Deployment Results
func (c *NoderClient) ReportDeployments(ctx context.Context, items []model.DeploymentReportItem) (*model.DeploymentsReportResponseData, error) {
	if len(items) == 0 {
		return &model.DeploymentsReportResponseData{Accepted: 0}, nil
	}

	req := model.DeploymentsReportRequest{Items: items}
	var resp model.Response[model.DeploymentsReportResponseData]
	err := c.doRequest(ctx, http.MethodPost, "/api/agent/v1/deployments/report", nil, req, &resp)
	if err != nil {
		return nil, err
	}
	if resp.Code != 0 {
		return nil, fmt.Errorf("deployments report returned code %d: %s", resp.Code, resp.Message)
	}
	return &resp.Data, nil
}

// 7.1 Report Traffic (P1)
func (c *NoderClient) ReportTraffic(ctx context.Context, req *model.TrafficReportRequest) error {
	var resp model.Response[model.TrafficReportResponseData]
	err := c.doRequest(ctx, http.MethodPost, "/api/agent/v1/traffic/report", nil, req, &resp)
	if err != nil {
		return err
	}
	if resp.Code != 0 {
		return fmt.Errorf("traffic report returned code %d: %s", resp.Code, resp.Message)
	}
	return nil
}
