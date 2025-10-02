package instagram

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"instagram-user-processor/pkg/database"
	"instagram-user-processor/pkg/external"
	"net/http"
	"sync"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/rs/zerolog/log"
)

// GetUserHandler handles single user requests - WORKING IMPLEMENTATION
// GET /api/v1/instagram/user/:username
func GetUserHandler(c *gin.Context) {
	username := c.Param("username")
	if username == "" {
		c.JSON(http.StatusBadRequest, gin.H{
			"error": "username is required",
		})
		return
	}

	// Get user data from database first
	user, err := database.GetUserByUsername(c.Request.Context(), username)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		log.Error().Err(err).Str("username", username).Msg("database error")
		c.JSON(http.StatusInternalServerError, gin.H{
			"error": "database error",
		})
		return
	}

	source := "database"
	// If user not found in database, scrape from RocketAPI
	if errors.Is(err, sql.ErrNoRows) {
		log.Info().Str("username", username).Msg("user not found in database, scraping from RocketAPI")

		scrapedUser, err := external.ScrapeInstagramUser(c.Request.Context(), username)
		if err != nil {
			log.Error().Err(err).Str("username", username).Msg("failed to scrape user")
			c.JSON(http.StatusNotFound, gin.H{
				"error": fmt.Sprintf("user not found: %s", username),
			})
			return
		}

		// Store in database
		if err := database.UpsertUser(c.Request.Context(), scrapedUser); err != nil {
			log.Error().Err(err).Str("username", username).Msg("failed to store user")
		}

		user = scrapedUser
		source = "rocketapi"
	}

	// Get detailed stats
	stats, err := database.GetUserStats(c.Request.Context(), user.ID)
	if err != nil {
		log.Error().Err(err).Str("user_id", user.ID).Msg("failed to get user stats")
		// Continue without stats
	}

	response := UserResponse{
		User:  *user,
		Stats: stats,
		Meta: ResponseMeta{
			ProcessedAt: time.Now(),
			Source:      source,
		},
	}

	c.JSON(http.StatusOK, response)
}

// GetUserStatsHandler gets detailed user statistics
// GET /api/v1/instagram/users/:id/stats
func GetUserStatsHandler(c *gin.Context) {
	userID := c.Param("id")
	if userID == "" {
		c.JSON(http.StatusBadRequest, gin.H{
			"error": "user ID is required",
		})
		return
	}

	stats, err := database.GetUserStats(c.Request.Context(), userID)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			c.JSON(http.StatusNotFound, gin.H{
				"error": "user not found",
			})
			return
		}
		log.Error().Err(err).Str("user_id", userID).Msg("failed to get user stats")
		c.JSON(http.StatusInternalServerError, gin.H{
			"error": "failed to get user stats",
		})
		return
	}

	c.JSON(http.StatusOK, stats)
}

// BatchProcessUsersHandler handles batch user processing requests
// POST /api/v1/instagram/users/batch
//
// THIS IS THE MAIN CHALLENGE FOR CANDIDATES TO IMPLEMENT
func BatchProcessUsersHandler(c *gin.Context) {
	var req BatchRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{
			"error":   "invalid request format",
			"details": err.Error(),
		})
		return
	}

	// Validate request
	if len(req.Usernames) == 0 {
		c.JSON(http.StatusBadRequest, gin.H{
			"error": "usernames array cannot be empty",
		})
		return
	}

	if len(req.Usernames) > 100 {
		c.JSON(http.StatusBadRequest, gin.H{
			"error": "maximum 100 users per batch",
		})
		return
	}

	// Set defaults
	if req.MaxConcurrency <= 0 {
		req.MaxConcurrency = 5 // Default concurrency
	}
	if req.MaxConcurrency > 20 {
		req.MaxConcurrency = 20 // Max allowed concurrency
	}

	if req.TimeoutSeconds <= 0 {
		req.TimeoutSeconds = 300 // Default 5 minutes
	}

	log.Info().
		Int("user_count", len(req.Usernames)).
		Int("max_concurrency", req.MaxConcurrency).
		Int("timeout", req.TimeoutSeconds).
		Msg("starting batch user processing")

	// TODO: CANDIDATE IMPLEMENTS THIS

	// Get user data from database first
	existingUsers, err := database.GetUsersByUsername(c.Request.Context(), req.Usernames)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		log.Error().Err(err).Msg("database error")
		c.JSON(http.StatusInternalServerError, gin.H{
			"error": "database error",
		})
		return
	}

	// Create a map of found usernames for quick lookup
	foundUsernames := make(map[string]bool)
	for _, user := range existingUsers {
		foundUsernames[user.Username] = true
	}

	// Find usernames that were not returned by the query but were in the request
	var missingUsernames []string
	for _, username := range req.Usernames {
		if !foundUsernames[username] {
			missingUsernames = append(missingUsernames, username)
		}
	}

	log.Info().
		Int("existing_users", len(existingUsers)).
		Int("missing_users", len(missingUsernames)).
		Strs("missing_usernames", missingUsernames).
		Msg("analyzed database results")

	// Create timeout context
	ctx, cancel := context.WithTimeout(c.Request.Context(), time.Duration(req.TimeoutSeconds)*time.Second)
	defer cancel()

	// Process missing usernames concurrently
	var newlyScrapedUsers []*database.User
	var failedCount int
	if len(missingUsernames) > 0 {
		newlyScrapedUsers, failedCount = processMissingUsersConcurrently(ctx, missingUsernames, req.MaxConcurrency)
	}

	response := BatchApiResponse{
		FoundUsernames:  len(foundUsernames),
		NewUsernames:    len(newlyScrapedUsers),
		FailedUsernames: failedCount,
	}

	c.JSON(http.StatusOK, response)
}

// processMissingUsersConcurrently processes missing users with controlled concurrency
func processMissingUsersConcurrently(ctx context.Context, missingUsernames []string, maxConcurrency int) ([]*database.User, int) {
	// Create channels for work distribution and results
	usernameChan := make(chan string, len(missingUsernames))
	resultChan := make(chan *database.User, len(missingUsernames))

	// Start workers
	var wg sync.WaitGroup
	for i := 0; i < maxConcurrency; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for username := range usernameChan {
				select {
				case <-ctx.Done():
					return
				default:
					// Scrape user from external API
					scrapedUser, err := external.ScrapeInstagramUser(ctx, username)
					if err != nil {
						log.Error().Err(err).Str("username", username).Msg("failed to scrape user")
						resultChan <- nil
						continue
					}

					// Store in database
					if err := database.UpsertUser(ctx, scrapedUser); err != nil {
						log.Error().Err(err).Str("username", username).Msg("failed to store user")
					} else {
						log.Info().
							Str("username", scrapedUser.Username).
							Str("user_id", scrapedUser.ID).
							Msg("successfully stored user in database")
					}

					resultChan <- scrapedUser
				}
			}
		}()
	}

	// Send usernames to workers
	go func() {
		defer close(usernameChan)
		for _, username := range missingUsernames {
			select {
			case <-ctx.Done():
				return
			case usernameChan <- username:
			}
		}
	}()

	// Wait for workers to complete
	go func() {
		wg.Wait()
		close(resultChan)
	}()

	// Collect results
	var scrapedUsers []*database.User
	failedCount := 0
	for user := range resultChan {
		if user != nil {
			scrapedUsers = append(scrapedUsers, user)
		} else {
			failedCount++
		}
	}

	log.Info().
		Int("successful_scrapes", len(scrapedUsers)).
		Int("failed_scrapes", failedCount).
		Int("total_attempted", len(missingUsernames)).
		Msg("completed concurrent user processing")

	return scrapedUsers, failedCount
}
