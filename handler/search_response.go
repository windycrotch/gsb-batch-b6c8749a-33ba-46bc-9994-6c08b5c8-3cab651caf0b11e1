package handler

import (
	"fmt"
	"net/http"
	"strconv"

	"github.com/gin-gonic/gin"
	"github.com/guohuiyuan/go-music-api/service"
	"github.com/guohuiyuan/music-lib/model"
)

// searchData builds the Data payload for every /music/search response. The
// legacy keys type/songs/playlists/albums keep their exact names and shapes;
// failure visibility is added alongside them (never replacing the result
// lists). failures is always a non-nil JSON array so callers can rely on the
// field existing.
func searchData(
	searchType string,
	songs []model.Song,
	playlists []model.Playlist,
	albums []model.Playlist,
	failures []service.SourceFailure,
	totalSources int,
	succeededSources int,
) gin.H {
	if failures == nil {
		failures = make([]service.SourceFailure, 0)
	}
	failedSources := make([]string, 0, len(failures))
	for _, failure := range failures {
		failedSources = append(failedSources, failure.Source)
	}
	allFailed := totalSources > 0 && len(failures) == totalSources
	return gin.H{
		"type":              searchType,
		"songs":             songs,
		"playlists":         playlists,
		"albums":            albums,
		"failures":          failures,
		"failed_sources":    failedSources,
		"partial":           len(failures) > 0 && !allFailed,
		"all_failed":        allFailed,
		"total_sources":     totalSources,
		"succeeded_sources": succeededSources,
	}
}

// writeSearchAggregate serializes a search aggregation. Partial failures still
// produce HTTP 200 with the collected results plus the failure list; when every
// requested source failed it returns 502 with a non-success envelope so callers
// can never mistake the response for a complete successful search.
func writeSearchAggregate(c *gin.Context, agg service.SearchAggregate) {
	if agg.AllFailed() {
		c.JSON(http.StatusBadGateway, Response{
			Code: http.StatusBadGateway,
			Msg:  fmt.Sprintf("全部 %d 个音乐平台搜索失败，未获取到任何结果", len(agg.Sources)),
			Data: searchData(agg.SearchType, agg.Songs, agg.Playlists, agg.Albums,
				agg.Failures, len(agg.Sources), agg.SucceededSources),
		})
		return
	}
	c.JSON(http.StatusOK, Response{
		Code: http.StatusOK,
		Msg:  "success",
		Data: searchData(agg.SearchType, agg.Songs, agg.Playlists, agg.Albums,
			agg.Failures, len(agg.Sources), agg.SucceededSources),
	})
}

// writeLinkSearchSuccess preserves the legacy link-parse success payload shape
// while adding the same failure-visibility fields used by keyword aggregation.
func writeLinkSearchSuccess(c *gin.Context, searchType string, songs []model.Song, playlists []model.Playlist, albums []model.Playlist) {
	c.JSON(http.StatusOK, Response{
		Code: http.StatusOK,
		Msg:  "success",
		Data: searchData(searchType, songs, playlists, albums, nil, 0, 0),
	})
}

// setQualityHeaders exposes the negotiated tier through headers that always
// agree with the JSON body's quality field. X-Audio-Quality is the actual
// delivered tier; X-Audio-Quality-Requested is the canonical requested tier and
// X-Audio-Quality-Degraded tells whether the resolver fell to a lower tier.
func setQualityHeaders(c *gin.Context, resolution service.ResolvedAudioQuality) {
	c.Header("X-Audio-Quality", resolution.Quality)
	if resolution.RequestedQuality != "" {
		c.Header("X-Audio-Quality-Requested", resolution.RequestedQuality)
	}
	c.Header("X-Audio-Quality-Degraded", strconv.FormatBool(resolution.Degraded))
}
