package client

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/qualvey/xgent/config"
	"github.com/qualvey/xgent/internal/model"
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

func newRequestID() string {
	return "req_" + uuid.NewString()
}

// APIError 携带 HTTP 状态码与截断 body，便于可观测（status+body 截断 1k）
type APIError struct {
	Status    int
	Code      int
	Message   string
	Body      string
	ErrCode   string
	RequestID string
}

func (e *APIError) Error() string {
	if e.Code != 0 || e.ErrCode != "" {
		return fmt.Sprintf("noder api error (status %d, req_id: %s): %s (code: %d, err: %s)", e.Status, e.RequestID, e.Message, e.Code, e.ErrCode)
	}
	return fmt.Sprintf("noder api error (status %d, req_id: %s): %s", e.Status, e.RequestID, e.Body)
}

// IsUnauthorized 401 鉴权失败
func IsUnauthorized(err error) bool {
	var apiErr *APIError
	if errors.As(err, &apiErr) {
		return apiErr.Status == http.StatusUnauthorized
	}
	return false
}

// IsConflict 409 或 stale_revision 冲突，需重新全量拉取
func IsConflict(err error) bool {
	var apiErr *APIError
	if errors.As(err, &apiErr) {
		if apiErr.Status == http.StatusConflict {
			return true
		}
		if strings.Contains(strings.ToLower(apiErr.Message), "stale_revision") ||
			strings.Contains(strings.ToLower(apiErr.ErrCode), "stale") {
			return true
		}
	}
	// 兼容旧的 plain error 文本
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "stale_revision") && strings.Contains(msg, "409")
}

func truncateBody(s string, limit int) string {
	if len(s) > limit {
		return s[:limit] + "...[truncated]"
	}
	return s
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

	reqID := newRequestID()
	req.Header.Set("X-Request-ID", reqID)
	req.Header.Set("X-Agent-Token", c.token)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")

	startTime := time.Now()
	resp, err := c.httpClient.Do(req)
	durationMs := float64(time.Since(startTime).Microseconds()) / 1000.0

	if err != nil {
		return fmt.Errorf("http request %s %s failed (status 0, req_id: %s, duration_ms: %.2f): %w", method, path, reqID, durationMs, err)
	}
	defer resp.Body.Close()

	bodyBytes, err := io.ReadAll(resp.Body)
	if err != nil {
		return fmt.Errorf("failed to read response body (req_id: %s): %w", reqID, err)
	}

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		var errResp model.Response[any]
		if jsonErr := json.Unmarshal(bodyBytes, &errResp); jsonErr == nil && (errResp.Message != "" || errResp.Error != "") {
			return &APIError{
				Status:    resp.StatusCode,
				Code:      errResp.Code,
				Message:   errResp.Message,
				Body:      truncateBody(string(bodyBytes), 1024),
				ErrCode:   errResp.Error,
				RequestID: reqID,
			}
		}

		// 非 JSON（网关 502 HTML 等）截断 1k 记录
		return &APIError{
			Status:    resp.StatusCode,
			Message:   truncateBody(string(bodyBytes), 1024),
			Body:      truncateBody(string(bodyBytes), 1024),
			RequestID: reqID,
		}
	}

	slog.Debug("noder http request completed",
		slog.String("method", method),
		slog.String("path", path),
		slog.String("request_id", reqID),
		slog.Int("status", resp.StatusCode),
		slog.Float64("duration_ms", durationMs),
	)

	if respData != nil {
		if err := json.Unmarshal(bodyBytes, respData); err != nil {
			return fmt.Errorf("failed to decode response json (req_id: %s): %w", reqID, err)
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

// FetchNodeConfig GET /api/agent/v1/config 拉取端点网络拓扑配置 (Inbound, Outbound, Routing)
func (c *NoderClient) FetchNodeConfig(ctx context.Context) (*model.NodeConfigResponseData, error) {
	var resp model.Response[model.NodeConfigResponseData]
	err := c.doRequest(ctx, http.MethodGet, "/api/agent/v1/config", nil, nil, &resp)
	if err != nil {
		return nil, err
	}
	if resp.Code != 0 {
		return nil, fmt.Errorf("fetch node config returned code %d: %s", resp.Code, resp.Message)
	}
	return &resp.Data, nil
}

// ReportHealth POST /api/agent/v1/health/report 上报四维健康与合规巡检异常
func (c *NoderClient) ReportHealth(ctx context.Context, req *model.HealthReportRequest) (*model.HealthReportResponseData, error) {
	var resp model.Response[model.HealthReportResponseData]
	err := c.doRequest(ctx, http.MethodPost, "/api/agent/v1/health/report", nil, req, &resp)
	if err != nil {
		return nil, err
	}
	if resp.Code != 0 {
		return nil, fmt.Errorf("health report returned code %d: %s", resp.Code, resp.Message)
	}
	return &resp.Data, nil
}

// SyncState POST /api/agent/v1/state/sync 全量对账：上报 present，服务端返回 drift
func (c *NoderClient) SyncState(ctx context.Context, req *model.StateSyncRequest) (*model.StateSyncResponseData, error) {
	if req.Present == nil {
		req.Present = []model.StateSyncPresentItem{}
	}
	var resp model.Response[model.StateSyncResponseData]
	err := c.doRequest(ctx, http.MethodPost, "/api/agent/v1/state/sync", nil, req, &resp)
	if err != nil {
		return nil, err
	}
	if resp.Code != 0 {
		// 业务层 stale_revision 也视为冲突，由调用方触发全量拉取
		if resp.Code == http.StatusConflict || strings.Contains(strings.ToLower(resp.Message), "stale_revision") {
			return &resp.Data, &APIError{
				Status:  http.StatusConflict,
				Code:    resp.Code,
				Message: resp.Message,
				ErrCode: "stale_revision",
			}
		}
		return nil, fmt.Errorf("state sync returned code %d: %s", resp.Code, resp.Message)
	}
	return &resp.Data, nil
}
