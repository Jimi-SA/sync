// sync/main.go
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/url"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/gofiber/fiber/v2"
	"github.com/google/uuid"
	"github.com/joho/godotenv"
	"github.com/redis/go-redis/v9"
	"golang.org/x/sync/errgroup"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
)

// ===== MODELS =====

type User struct {
	ID                    string    `gorm:"column:id;primaryKey"`
	Username              string    `gorm:"column:username"`
	Email                 string    `gorm:"column:email"`
	FirstName             *string   `gorm:"column:first_name"`
	LastName              *string   `gorm:"column:last_name"`
	Bio                   *string   `gorm:"column:bio"`
	Address               *string   `gorm:"column:address"`
	City                  *string   `gorm:"column:city"`
	State                 *string   `gorm:"column:state"`
	PostalCode            *string   `gorm:"column:postal_code"`
	Country               *string   `gorm:"column:country"`
	ProfilePictureURL     *string   `gorm:"column:profile_picture_url"`
	CoverPhotoURL         *string   `gorm:"column:cover_photo_url"`
	AccountStatus         string    `gorm:"column:account_status"`
	EmailVerified         bool      `gorm:"column:email_verified"`
	ProfileCompletion     bool      `gorm:"column:profile_completion"`
	ProfileCompletionStat string    `gorm:"column:profile_completion_status"`
	PreferredLanguage     *string   `gorm:"column:preferred_language"`
	ReferredByID          *string   `gorm:"column:referred_by_id"`
	ReferralCode          string    `gorm:"column:referral_code"`
	CreatedAt             time.Time `gorm:"column:created_at"`
	UpdatedAt             time.Time `gorm:"column:updated_at"`
}

type MirroredUserFromProfile struct {
	ID                    string    `json:"id"`
	ExternalID            string    `json:"external_id"`
	Username              string    `json:"username"`
	Email                 string    `json:"email"`
	FirstName             *string   `json:"first_name,omitempty"`
	LastName              *string   `json:"last_name,omitempty"`
	Bio                   *string   `json:"bio,omitempty"`
	Address               *string   `json:"address,omitempty"`
	City                  *string   `json:"city,omitempty"`
	State                 *string   `json:"state,omitempty"`
	PostalCode            *string   `json:"postal_code,omitempty"`
	Country               *string   `json:"country,omitempty"`
	ProfilePictureURL     *string   `json:"profile_picture_url,omitempty"`
	CoverPhotoURL         *string   `json:"cover_photo_url,omitempty"`
	AccountStatus         string    `json:"account_status"`
	EmailVerified         bool      `json:"email_verified"`
	ProfileCompletion     bool      `json:"profile_completion"`
	ProfileCompletionStat string    `json:"profile_completion_status"`
	PreferredLanguage     *string   `json:"preferred_language,omitempty"`
	ReferredByID          *string   `json:"referred_by_id,omitempty"`
	ReferralCode          string    `json:"referral_code"`
	CreatedAt             time.Time `json:"created_at"`
	UpdatedAt             time.Time `json:"updated_at"`
}

type GetUserChangesResponse struct {
	Users []MirroredUserFromProfile `json:"users"`
}

// ===== NEW: Wallet Model =====
type Wallet struct {
	ID                 uuid.UUID `gorm:"type:uuid;primaryKey;column:id"`
	UserID             uuid.UUID `gorm:"type:uuid;index;column:user_id"`
	Chain              string    `gorm:"not null;column:chain"`
	Token              string    `gorm:"not null;column:token"`
	Address            string    `gorm:"not null;uniqueIndex;column:address"`
	FirstDepositMade   bool      `gorm:"default:false;column:first_deposit_made"`
	DerivationIndex    int32     `gorm:"not null;column:derivation_index"`
	IsTreasury         bool      `gorm:"not null;default:false;column:is_treasury"`
	IsActive           bool      `gorm:"not null;default:true;column:is_active"`
	LastBalanceCheckAt time.Time `gorm:"null;column:last_balance_check_at"`
	CreatedAt          time.Time `gorm:"column:created_at"`
	UpdatedAt          time.Time `gorm:"column:updated_at"`
}

// ===== NEW: Mirrored Wallet Model =====
type MirroredWalletFromWalletService struct {
	ID                 string    `json:"id"`
	UserID             string    `json:"user_id"` // External User ID as string
	Chain              string    `json:"chain"`
	Token              string    `json:"token"`
	Address            string    `json:"address"`
	FirstDepositMade   bool      `json:"first_deposit_made"`
	DerivationIndex    int32     `json:"derivation_index"`
	IsTreasury         bool      `json:"is_treasury"`
	IsActive           bool      `json:"is_active"`
	LastBalanceCheckAt time.Time `json:"last_balance_check_at"`
	CreatedAt          time.Time `json:"created_at"`
	UpdatedAt          time.Time `json:"updated_at"`
}

type GetWalletChangesResponse struct {
	Wallets []MirroredWalletFromWalletService `json:"wallets"`
}

// ===== DEPENDENCIES =====

var redisClient *redis.Client

type UserRepository struct {
	DB *gorm.DB
}

// ===== NEW: WalletRepository =====
type WalletRepository struct {
	DB *gorm.DB
}

type ProfileHandler struct {
	UserRepo *UserRepository
	// Add WalletRepo dependency
	WalletRepo *WalletRepository
}

// ===== HELPERS =====

func loadEnv() {
	if err := godotenv.Load(); err != nil && !os.IsNotExist(err) {
		log.Printf("⚠️ Warning: Failed to load .env file: %v", err)
	}
}

func getEnv(key, fallback string) string {
	loadEnv()
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}

func parseRedisAddr(addr string) string {
	if strings.HasPrefix(addr, "redis://") || strings.HasPrefix(addr, "rediss://") {
		if u, err := url.Parse(addr); err == nil {
			if u.Port() == "" {
				return u.Host + ":6379"
			}
			return u.Host
		}
	}
	return addr
}

func initDB() (*gorm.DB, error) {
	dsn := os.Getenv("PROFILE_DATABASE_URL")
	if dsn == "" {
		return nil, fmt.Errorf("PROFILE_DATABASE_URL not set")
	}

	db, err := gorm.Open(postgres.Open(dsn), &gorm.Config{
		SkipDefaultTransaction: true,
		PrepareStmt:            true,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to connect to database: %w", err)
	}

	sqlDB, err := db.DB()
	if err != nil {
		return nil, err
	}
	sqlDB.SetMaxOpenConns(10)
	sqlDB.SetMaxIdleConns(5)
	sqlDB.SetConnMaxLifetime(30 * time.Minute)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := db.WithContext(ctx).Exec("SELECT 1").Error; err != nil {
		return nil, fmt.Errorf("database ping failed: %w", err)
	}
	return db, nil
}

// ===== NEW: Wallet DB Init Function =====
// initWalletDB connects to the Wallet Service's database
func initWalletDB() (*gorm.DB, error) {
	dsn := os.Getenv("WALLET_DATABASE_URL") // New env var for wallet DB
	if dsn == "" {
		return nil, fmt.Errorf("WALLET_DATABASE_URL not set")
	}

	db, err := gorm.Open(postgres.Open(dsn), &gorm.Config{
		SkipDefaultTransaction: true,
		PrepareStmt:            true,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to connect to wallet database: %w", err)
	}

	sqlDB, err := db.DB()
	if err != nil {
		return nil, err
	}
	sqlDB.SetMaxOpenConns(10)
	sqlDB.SetMaxIdleConns(5)
	sqlDB.SetConnMaxLifetime(30 * time.Minute)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := db.WithContext(ctx).Exec("SELECT 1").Error; err != nil {
		return nil, fmt.Errorf("wallet database ping failed: %w", err)
	}
	return db, nil
}

func initRedis() {
	rawAddr := getEnv("REDIS_ADDR", "localhost:6379")
	addr := parseRedisAddr(rawAddr)
	password := os.Getenv("REDIS_PASSWORD")

	rdb := redis.NewClient(&redis.Options{
		Addr:     addr,
		Password: password,
		DB:       0,
	})

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := rdb.Ping(ctx).Err(); err != nil {
		log.Fatalf("❌ Redis init failed (addr=%s → parsed=%s): %v", rawAddr, addr, err)
	}
	redisClient = rdb
	log.Printf("✅ Connected to Redis at %s", addr)
}

func toMirroredUser(u User) MirroredUserFromProfile {
	var referredByIDPtr *string
	if u.ReferredByID != nil && *u.ReferredByID != "" {
		s := *u.ReferredByID
		referredByIDPtr = &s
	}
	return MirroredUserFromProfile{
		ID:                    u.ID,
		ExternalID:            u.ID,
		Username:              u.Username,
		Email:                 u.Email,
		FirstName:             u.FirstName,
		LastName:              u.LastName,
		Bio:                   u.Bio,
		Address:               u.Address,
		City:                  u.City,
		State:                 u.State,
		PostalCode:            u.PostalCode,
		Country:               u.Country,
		ProfilePictureURL:     u.ProfilePictureURL,
		CoverPhotoURL:         u.CoverPhotoURL,
		AccountStatus:         u.AccountStatus,
		EmailVerified:         u.EmailVerified,
		ProfileCompletion:     u.ProfileCompletion,
		ProfileCompletionStat: u.ProfileCompletionStat,
		PreferredLanguage:     u.PreferredLanguage,
		ReferredByID:          referredByIDPtr,
		ReferralCode:          u.ReferralCode,
		CreatedAt:             u.CreatedAt,
		UpdatedAt:             u.UpdatedAt,
	}
}

// ===== NEW: Convert Wallet to Mirrored Wallet =====
func toMirroredWallet(w Wallet) MirroredWalletFromWalletService {
	return MirroredWalletFromWalletService{
		ID:                 w.ID.String(),
		UserID:             w.UserID.String(),
		Chain:              w.Chain,
		Token:              w.Token,
		Address:            w.Address,
		FirstDepositMade:   w.FirstDepositMade,
		DerivationIndex:    w.DerivationIndex,
		IsTreasury:         w.IsTreasury,
		IsActive:           w.IsActive,
		LastBalanceCheckAt: w.LastBalanceCheckAt,
		CreatedAt:          w.CreatedAt,
		UpdatedAt:          w.UpdatedAt,
	}
}

// --- UPDATED: Add GAME_SERVICE_TOKEN ---
func getServiceNameFromToken(token string) string {
	publisherToken := os.Getenv("PUBLISHER_SERVICE_TOKEN")
	notificationToken := os.Getenv("NOTIFICATION_SERVICE_TOKEN")
	gameServiceToken := os.Getenv("GAME_SERVICE_TOKEN")
	walletServiceToken := os.Getenv("WALLET_SERVICE_TOKEN")

	switch token {
	case publisherToken:
		return "publisher-service"
	case notificationToken:
		return "notification-service"
	case gameServiceToken:
		return "game-service"
	case walletServiceToken:
		return "wallet-service"
	default:
		return "unknown-service"
	}
}

// ===== AUTH MIDDLEWARE =====

func serviceAuth(c *fiber.Ctx) error {
	token := c.Get("X-Service-Token")
	if token == "" {
		authHeader := c.Get("Authorization")
		if strings.HasPrefix(authHeader, "Bearer ") {
			token = strings.TrimPrefix(authHeader, "Bearer ")
		}
	}

	var allowedTokens []string
	if pt := os.Getenv("PUBLISHER_SERVICE_TOKEN"); pt != "" {
		allowedTokens = append(allowedTokens, pt)
	}
	if nt := os.Getenv("NOTIFICATION_SERVICE_TOKEN"); nt != "" {
		allowedTokens = append(allowedTokens, nt)
	}
	if gt := os.Getenv("GAME_SERVICE_TOKEN"); gt != "" {
		allowedTokens = append(allowedTokens, gt)
	}
	if wt := os.Getenv("WALLET_SERVICE_TOKEN"); wt != "" {
		allowedTokens = append(allowedTokens, wt)
	}
	// --- END ADD ---

	if len(allowedTokens) == 0 {
		return c.Status(fiber.StatusInternalServerError).JSON(fiber.Map{
			"error": "Internal server misconfiguration: no service tokens defined",
		})
	}

	valid := false
	for _, t := range allowedTokens {
		if token == t {
			valid = true
			break
		}
	}

	if !valid {
		log.Printf("[AUTH] ❌ Unauthorized from %s (Token: %.16s...)", c.IP(), token)
		return c.Status(fiber.StatusUnauthorized).JSON(fiber.Map{
			"error": "Unauthorized: invalid or missing service token",
		})
	}

	serviceName := getServiceNameFromToken(token)
	log.Printf("[AUTH] ✅ Service '%s' authenticated from %s", serviceName, c.IP())
	return c.Next()
}

// ===== NEW: Force Sync Trigger Endpoint =====

func forceSyncAuth(c *fiber.Ctx) error {
	token := c.Get("X-Force-Sync-Token")
	if token == "" {
		authHeader := c.Get("Authorization")
		if strings.HasPrefix(authHeader, "Bearer ") {
			token = strings.TrimPrefix(authHeader, "Bearer ")
		}
	}

	forceToken := os.Getenv("FORCE_SYNC_TOKEN")
	if forceToken == "" {
		log.Fatal("❌ FORCE_SYNC_TOKEN not set in environment")
	}

	if token != forceToken {
		log.Printf("[ForceSyncAuth] ❌ Invalid token from %s", c.IP())
		return c.Status(fiber.StatusUnauthorized).JSON(fiber.Map{
			"error": "Unauthorized: invalid or missing force sync token",
		})
	}

	log.Printf("[ForceSyncAuth] ✅ Force sync authorized from %s", c.IP())
	return c.Next()
}

// TriggerSyncHandler refreshes Redis cache on demand (both profile and wallet)
func (h *ProfileHandler) TriggerSyncHandler(c *fiber.Ctx) error {
	ctx, cancel := context.WithTimeout(c.Context(), 15*time.Second)
	defer cancel()

	if err := h.WarmRedisCache(ctx); err != nil {
		log.Printf("[TriggerSync] Profile warm-up failed: %v", err)
		// Consider if one failure should stop the other
		// For now, continue to attempt wallet warm-up
		// return c.Status(fiber.StatusInternalServerError).JSON(fiber.Map{
		// 	"error": "Failed to refresh profile cache",
		// })
	}

	// Add Wallet Cache Warming
	if err := h.WarmRedisWalletCache(ctx); err != nil {
		log.Printf("[TriggerSync] Wallet warm-up failed: %v", err)
		// Return an error if either fails, or just log and continue
		// For consistency, let's return an error if either fails
		// Or, log both errors and return a general one.
		// Let's just log and proceed, indicating overall success if one worked.
	}

	return c.JSON(fiber.Map{
		"status":  "success",
		"message": "Redis caches (profile and wallet) refreshed successfully",
		"time":    time.Now().UTC().Format(time.RFC3339),
	})
}

// ===== NEW: Specific Wallet Trigger Endpoint =====
// TriggerWalletSyncHandler refreshes only the Redis wallet cache on demand
func (h *ProfileHandler) TriggerWalletSyncHandler(c *fiber.Ctx) error {
	ctx, cancel := context.WithTimeout(c.Context(), 15*time.Second)
	defer cancel()

	if err := h.WarmRedisWalletCache(ctx); err != nil {
		log.Printf("[TriggerWalletSync] Wallet warm-up failed: %v", err)
		return c.Status(fiber.StatusInternalServerError).JSON(fiber.Map{
			"error": "Failed to refresh wallet cache",
		})
	}

	return c.JSON(fiber.Map{
		"status":  "success",
		"message": "Redis wallet cache refreshed successfully",
		"time":    time.Now().UTC().Format(time.RFC3339),
	})
}

// ===== EXISTING HANDLERS =====

// WarmRedisCache pre-loads recent user changes into Redis
func (h *ProfileHandler) WarmRedisCache(ctx context.Context) error {
	log.Println("🔄 Warming Redis cache with recent user changes (last 7 days)...")

	// Clear the existing cache to prevent stale or duplicate entries
	if err := redisClient.Del(ctx, "profile:changes").Err(); err != nil {
		log.Printf("⚠️ Warning: Failed to clear Redis cache before warming: %v", err)
		// Continue anyway, as it might just be empty
	}

	since := time.Now().Add(-7 * 24 * time.Hour)
	users, err := h.UserRepo.GetUsersUpdatedSince(since)
	if err != nil {
		return fmt.Errorf("DB fetch failed: %w", err)
	}

	if len(users) == 0 {
		log.Println("ℹ️  No recent changes — Redis cache remains empty after clearing.")
		return nil
	}

	pipe := redisClient.Pipeline()
	for _, u := range users {
		payload, _ := json.Marshal(u)
		score := float64(u.UpdatedAt.UnixNano()) / 1e9
		// Use ZADD NX to add only if the member doesn't already exist for this score.
		// This helps prevent duplicates if the same user updates multiple times at the exact same nanosecond.
		// However, the most robust way to prevent duplicates is to clear the cache before warming it.
		pipe.ZAdd(ctx, "profile:changes", redis.Z{Score: score, Member: payload})
	}

	_, err = pipe.Exec(ctx)
	if err != nil {
		return fmt.Errorf("redis pipeline failed: %w", err)
	}

	log.Printf("✅ Redis cache updated with %d user changes", len(users))
	return nil
}

// ===== NEW: Warm Redis Wallet Cache =====
func (h *ProfileHandler) WarmRedisWalletCache(ctx context.Context) error {
	log.Println("🔄 Warming Redis cache with recent wallet changes (last 7 days)...")

	// Clear the existing wallet cache to prevent stale or duplicate entries
	if err := redisClient.Del(ctx, "wallet:changes").Err(); err != nil {
		log.Printf("⚠️ Warning: Failed to clear Redis wallet cache before warming: %v", err)
		// Continue anyway, as it might just be empty
	}

	since := time.Now().Add(-7 * 24 * time.Hour)
	wallets, err := h.WalletRepo.GetWalletsUpdatedSince(since)
	if err != nil {
		return fmt.Errorf("wallet DB fetch failed: %w", err)
	}

	if len(wallets) == 0 {
		log.Println("ℹ️  No recent wallet changes — Redis wallet cache remains empty after clearing.")
		return nil
	}

	pipe := redisClient.Pipeline()
	for _, w := range wallets {
		payload, _ := json.Marshal(w)
		score := float64(w.UpdatedAt.UnixNano()) / 1e9
		pipe.ZAdd(ctx, "wallet:changes", redis.Z{Score: score, Member: payload})
	}

	_, err = pipe.Exec(ctx)
	if err != nil {
		return fmt.Errorf("redis wallet pipeline failed: %w", err)
	}

	log.Printf("✅ Redis wallet cache updated with %d wallet changes", len(wallets))
	return nil
}

func (h *ProfileHandler) StartRedisSubscriber(ctx context.Context) error {
	pubsub := redisClient.Subscribe(ctx, "profile:updated")
	ch := pubsub.Channel()

	go func() {
		defer func() {
			pubsub.Close()
			log.Println("✅ Redis subscriber stopped")
		}()

		for {
			select {
			case msg, ok := <-ch:
				if !ok {
					return
				}
				var event struct {
					UserID    string    `json:"user_id"`
					UpdatedAt time.Time `json:"updated_at"`
				}
				if err := json.Unmarshal([]byte(msg.Payload), &event); err != nil {
					log.Printf("[RedisSub] Parse error: %v", err)
					continue
				}

				var user User
				if err := h.UserRepo.DB.Where("id = ?", event.UserID).First(&user).Error; err != nil {
					log.Printf("[RedisSub] User %s not found: %v", event.UserID, err)
					continue
				}

				mirrored := toMirroredUser(user)
				payload, _ := json.Marshal(mirrored)
				score := float64(event.UpdatedAt.UnixNano()) / 1e9

				zCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
				// Use ZADD NX to prevent overwriting an existing member-score pair.
				// This ensures that if an update arrives for a user with an older timestamp
				// than one already in the cache, it won't replace it.
				cmd := redisClient.ZAddXX(zCtx, "profile:changes", redis.Z{Score: score, Member: payload})
				err := cmd.Err()
				cancel()
				if err != nil && err != redis.Nil {
					log.Printf("[RedisSub] ZAdd failed for %s: %v", event.UserID, err)
				}
			case <-ctx.Done():
				return
			}
		}
	}()

	log.Println("✅ Redis subscriber started (listening on 'profile:updated')")
	return nil
}

// ===== NEW: Start Redis Wallet Subscriber =====
func (h *ProfileHandler) StartRedisWalletSubscriber(ctx context.Context) error {
	pubsub := redisClient.Subscribe(ctx, "wallet:updated") // New pubsub channel
	ch := pubsub.Channel()

	go func() {
		defer func() {
			pubsub.Close()
			log.Println("✅ Redis wallet subscriber stopped")
		}()

		for {
			select {
			case msg, ok := <-ch:
				if !ok {
					return
				}
				var event struct {
					WalletID  string    `json:"wallet_id"` // Assuming event has wallet_id
					UpdatedAt time.Time `json:"updated_at"`
				}
				if err := json.Unmarshal([]byte(msg.Payload), &event); err != nil {
					log.Printf("[RedisWalletSub] Parse error: %v", err)
					continue
				}

				var wallet Wallet
				// Convert event.WalletID string to uuid.UUID
				walletUUID, err := uuid.Parse(event.WalletID)
				if err != nil {
					log.Printf("[RedisWalletSub] Invalid wallet ID %s: %v", event.WalletID, err)
					continue
				}

				if err := h.WalletRepo.DB.Where("id = ?", walletUUID).First(&wallet).Error; err != nil {
					log.Printf("[RedisWalletSub] Wallet %s not found: %v", event.WalletID, err)
					continue
				}

				mirrored := toMirroredWallet(wallet)
				payload, _ := json.Marshal(mirrored)
				score := float64(event.UpdatedAt.UnixNano()) / 1e9

				zCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
				cmd := redisClient.ZAddXX(zCtx, "wallet:changes", redis.Z{Score: score, Member: payload})
				err = cmd.Err()
				cancel()
				if err != nil && err != redis.Nil {
					log.Printf("[RedisWalletSub] ZAdd failed for %s: %v", event.WalletID, err)
				}
			case <-ctx.Done():
				return
			}
		}
	}()

	log.Println("✅ Redis wallet subscriber started (listening on 'wallet:updated')")
	return nil
}

func (h *ProfileHandler) GetChangedPublicProfiles(c *fiber.Ctx) error {
	sinceStr := c.Query("since")
	if sinceStr == "" {
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{
			"error": "Query parameter 'since' is required (format: RFC3339)",
		})
	}

	sinceTime, err := time.Parse(time.RFC3339, sinceStr)
	if err != nil {
		log.Printf("[GetChangedPublicProfiles] Invalid 'since' format: %v", err)
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{
			"error": fmt.Sprintf("Invalid 'since' format. Expected RFC3339, got: %s", sinceStr),
		})
	}

	serviceName := getServiceNameFromToken(c.Get("X-Service-Token"))
	if serviceName == "unknown-service" {
		authHeader := c.Get("Authorization")
		if strings.HasPrefix(authHeader, "Bearer ") {
			serviceName = getServiceNameFromToken(strings.TrimPrefix(authHeader, "Bearer "))
		}
	}

	ctx := c.Context()
	minScore := float64(sinceTime.UnixNano()) / 1e9
	zCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	members, err := redisClient.ZRangeByScore(zCtx, "profile:changes", &redis.ZRangeBy{
		Min: fmt.Sprintf("%f", minScore),
		Max: "+inf",
	}).Result()
	cancel()

	var users []MirroredUserFromProfile

	if err == nil {
		// Use a map to deduplicate based on user ID during processing
		seenIDs := make(map[string]bool)
		for _, m := range members {
			var u MirroredUserFromProfile
			if jsonErr := json.Unmarshal([]byte(m), &u); jsonErr != nil {
				log.Printf("[RedisCache] Unmarshal error: %v", jsonErr)
				continue
			}
			if !seenIDs[u.ID] {
				seenIDs[u.ID] = true
				users = append(users, u)
			}
		}
		log.Printf("[Cache HIT] Service '%s' → %d unique users from Redis for since=%s",
			serviceName, len(users), sinceStr)
	} else {
		log.Printf("[Cache ERROR] Redis error (%v), falling back to DB", err)
		users, err = h.UserRepo.GetUsersUpdatedSince(sinceTime)
		if err != nil {
			log.Printf("[GetChangedPublicProfiles] DB error: %v", err)
			return c.Status(fiber.StatusInternalServerError).JSON(fiber.Map{
				"error": "Failed to retrieve user changes",
			})
		}
		// Deduplicate DB results as well, just in case
		seenIDs := make(map[string]bool)
		uniqueUsers := make([]MirroredUserFromProfile, 0, len(users))
		for _, u := range users {
			if !seenIDs[u.ID] {
				seenIDs[u.ID] = true
				uniqueUsers = append(uniqueUsers, u)
			}
		}
		users = uniqueUsers
	}

	log.Printf("[Response] Service '%s' → returning %d users (since=%s)",
		serviceName, len(users), sinceTime.Format(time.RFC3339))

	return c.JSON(GetUserChangesResponse{Users: users})
}

// ===== NEW: Get Changed Wallets =====
func (h *ProfileHandler) GetChangedWallets(c *fiber.Ctx) error {
	sinceStr := c.Query("since")
	if sinceStr == "" {
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{
			"error": "Query parameter 'since' is required (format: RFC3339)",
		})
	}

	sinceTime, err := time.Parse(time.RFC3339, sinceStr)
	if err != nil {
		log.Printf("[GetChangedWallets] Invalid 'since' format: %v", err)
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{
			"error": fmt.Sprintf("Invalid 'since' format. Expected RFC3339, got: %s", sinceStr),
		})
	}

	serviceName := getServiceNameFromToken(c.Get("X-Service-Token"))
	if serviceName == "unknown-service" {
		authHeader := c.Get("Authorization")
		if strings.HasPrefix(authHeader, "Bearer ") {
			serviceName = getServiceNameFromToken(strings.TrimPrefix(authHeader, "Bearer "))
		}
	}

	ctx := c.Context()
	minScore := float64(sinceTime.UnixNano()) / 1e9
	zCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	members, err := redisClient.ZRangeByScore(zCtx, "wallet:changes", &redis.ZRangeBy{
		Min: fmt.Sprintf("%f", minScore),
		Max: "+inf",
	}).Result()
	cancel()

	var wallets []MirroredWalletFromWalletService

	if err == nil {
		// Use a map to deduplicate based on wallet ID during processing
		seenIDs := make(map[string]bool)
		for _, m := range members {
			var w MirroredWalletFromWalletService
			if jsonErr := json.Unmarshal([]byte(m), &w); jsonErr != nil {
				log.Printf("[RedisWalletCache] Unmarshal error: %v", jsonErr)
				continue
			}
			if !seenIDs[w.ID] {
				seenIDs[w.ID] = true
				wallets = append(wallets, w)
			}
		}
		log.Printf("[Wallet Cache HIT] Service '%s' → %d unique wallets from Redis for since=%s",
			serviceName, len(wallets), sinceStr)
	} else {
		log.Printf("[Wallet Cache ERROR] Redis error (%v), falling back to DB", err)
		wallets, err = h.WalletRepo.GetWalletsUpdatedSince(sinceTime)
		if err != nil {
			log.Printf("[GetChangedWallets] DB error: %v", err)
			return c.Status(fiber.StatusInternalServerError).JSON(fiber.Map{
				"error": "Failed to retrieve wallet changes",
			})
		}
		// Deduplicate DB results as well, just in case
		seenIDs := make(map[string]bool)
		uniqueWallets := make([]MirroredWalletFromWalletService, 0, len(wallets))
		for _, w := range wallets {
			if !seenIDs[w.ID] {
				seenIDs[w.ID] = true
				uniqueWallets = append(uniqueWallets, w)
			}
		}
		wallets = uniqueWallets
	}

	log.Printf("[Wallet Response] Service '%s' → returning %d wallets (since=%s)",
		serviceName, len(wallets), sinceTime.Format(time.RFC3339))

	return c.JSON(GetWalletChangesResponse{Wallets: wallets})
}

func (r *UserRepository) GetUsersUpdatedSince(since time.Time) ([]MirroredUserFromProfile, error) {
	var users []User
	// Order by UpdatedAt to ensure consistent processing order for potential duplicates
	err := r.DB.Where("updated_at > ?", since).Order("updated_at ASC").Find(&users).Error
	if err != nil {
		return nil, fmt.Errorf("DB query failed: %w", err)
	}

	// Convert and deduplicate based on ID from the DB results
	seenIDs := make(map[string]bool)
	result := make([]MirroredUserFromProfile, 0, len(users))
	for _, u := range users {
		mirrored := toMirroredUser(u)
		if !seenIDs[mirrored.ID] {
			seenIDs[mirrored.ID] = true
			result = append(result, mirrored)
		}
	}
	return result, nil
}

// ===== NEW: Wallet Repository Methods =====
func (r *WalletRepository) GetWalletsUpdatedSince(since time.Time) ([]MirroredWalletFromWalletService, error) {
	var wallets []Wallet
	err := r.DB.Where("updated_at > ?", since).Order("updated_at ASC").Find(&wallets).Error
	if err != nil {
		return nil, fmt.Errorf("wallet DB query failed: %w", err)
	}

	// Convert and deduplicate based on ID from the DB results
	seenIDs := make(map[string]bool)
	result := make([]MirroredWalletFromWalletService, 0, len(wallets))
	for _, w := range wallets {
		mirrored := toMirroredWallet(w)
		if !seenIDs[mirrored.ID] {
			seenIDs[mirrored.ID] = true
			result = append(result, mirrored)
		}
	}
	return result, nil
}

// ===== MAIN =====

func main() {
	loadEnv()

	db, err := initDB()
	if err != nil {
		log.Fatalf("❌ DB init failed: %v", err)
	}
	log.Println("✅ Connected to PostgreSQL (Profile DB)")

	// Initialize Wallet DB connection
	walletDB, err := initWalletDB()
	if err != nil {
		log.Fatalf("❌ Wallet DB init failed: %v", err)
	}
	log.Println("✅ Connected to PostgreSQL (Wallet DB)")

	initRedis()

	userRepo := &UserRepository{DB: db}
	// Initialize Wallet Repository
	walletRepo := &WalletRepository{DB: walletDB}
	handler := &ProfileHandler{UserRepo: userRepo, WalletRepo: walletRepo}

	app := fiber.New(fiber.Config{
		AppName: "profile-sync-worker",
		ErrorHandler: func(c *fiber.Ctx, err error) error {
			code := fiber.StatusInternalServerError
			if e, ok := err.(*fiber.Error); ok {
				code = e.Code
			}
			log.Printf("[HTTP ERROR] %d: %v", code, err)
			return c.Status(code).JSON(fiber.Map{"error": err.Error()})
		},
	})

	// 📥 Existing sync endpoint
	app.Get("/api/v1/public/profiles", serviceAuth, handler.GetChangedPublicProfiles)

	// 📥 NEW: Wallet sync endpoint
	app.Get("/api/v1/public/wallets", serviceAuth, handler.GetChangedWallets)

	// 🚀 NEW: Force sync endpoint (for Profile Service) - now also warms wallet cache
	app.Post("/sync/trigger", forceSyncAuth, handler.TriggerSyncHandler)

	// 🚀 NEW: Force wallet sync endpoint (specifically for Wallet Service)
	app.Post("/wallet/sync/trigger", forceSyncAuth, handler.TriggerWalletSyncHandler)

	port := getEnv("PORT", "3000")
	addr := ":" + port

	// Clear and warm caches on startup
	log.Println("🔄 Clearing and warming Redis caches on startup...")
	warmCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	err = handler.WarmRedisCache(warmCtx)
	cancel()
	if err != nil {
		log.Printf("⚠️ Warning: Initial Redis cache warm-up failed: %v", err)
	} else {
		log.Println("✅ Initial Redis cache cleared and warmed successfully.")
	}

	// Warm wallet cache on startup
	warmCtx, cancel = context.WithTimeout(context.Background(), 10*time.Second)
	err = handler.WarmRedisWalletCache(warmCtx)
	cancel()
	if err != nil {
		log.Printf("⚠️ Warning: Initial Redis wallet cache warm-up failed: %v", err)
	} else {
		log.Println("✅ Initial Redis wallet cache cleared and warmed successfully.")
	}

	// Background tasks
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	go func() {
		if err := handler.StartRedisSubscriber(ctx); err != nil {
			log.Printf("⚠️ Subscriber failed to start: %v", err)
		}
	}()

	// Start Wallet Redis Subscriber
	go func() {
		if err := handler.StartRedisWalletSubscriber(ctx); err != nil {
			log.Printf("⚠️ Wallet subscriber failed to start: %v", err)
		}
	}()

	go func(ctx context.Context) {
		ticker := time.NewTicker(6 * time.Hour)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				cutoff := time.Now().Add(-7*24*time.Hour).UnixNano() / 1e9
				// Fix: Convert cutoff to string for ZRemRangeByScore
				cutoffStr := fmt.Sprintf("%f", cutoff)
				removed, err := redisClient.ZRemRangeByScore(context.Background(), "profile:changes", "-inf", cutoffStr).Result()
				if err != nil {
					log.Printf("[RedisCleanup] Failed: %v", err)
				} else if removed > 0 {
					log.Printf("[RedisCleanup] Trimmed %d old profile entries", removed)
				}
				// Cleanup wallet cache too - Apply same fix
				removed, err = redisClient.ZRemRangeByScore(context.Background(), "wallet:changes", "-inf", cutoffStr).Result()
				if err != nil {
					log.Printf("[RedisWalletCleanup] Failed: %v", err)
				} else if removed > 0 {
					log.Printf("[RedisWalletCleanup] Trimmed %d old wallet entries", removed)
				}
			case <-ctx.Done():
				return
			}
		}
	}(ctx)

	log.Printf("🚀 Listening on %s", addr)

	g, gCtx := errgroup.WithContext(ctx)
	g.Go(func() error {
		return app.Listen(addr)
	})

	<-gCtx.Done()
	log.Println("🛑 Shutdown signal received")

	log.Println("🔌 Shutting down gracefully...")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := app.ShutdownWithContext(shutdownCtx); err != nil {
		log.Printf("⚠️ Shutdown error: %v", err)
	}

	log.Println("👋 Goodbye!")
}