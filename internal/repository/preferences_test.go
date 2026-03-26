package repository

import (
	"testing"

	"git.xsenth.com/neosenth/vihi-notification-service/internal/models"
)

func TestPreferenceEnabledForNotificationType(t *testing.T) {
	base := &models.NotificationPreferences{
		Likes:            true,
		Comments:         true,
		Follows:          true,
		Mentions:         true,
		Replies:          true,
		Messages:         true,
		VideoUpdates:     true,
		Marketing:        true,
		PauseAll:         false,
		NewJobPostings:   true,
		BidStatusUpdates: true,
		Newsletter:       true,
	}

	cases := []struct {
		name      string
		prefs     *models.NotificationPreferences
		notifType string
		want      bool
	}{
		{
			name:      "pause all overrides likes",
			prefs:     &models.NotificationPreferences{PauseAll: true, Likes: true},
			notifType: models.NotificationTypeLike,
			want:      false,
		},
		{
			name:      "new job postings uses dedicated toggle",
			prefs:     base,
			notifType: models.NotificationTypeNewJobPosting,
			want:      true,
		},
		{
			name:      "new bid uses bid status toggle",
			prefs:     &models.NotificationPreferences{BidStatusUpdates: false},
			notifType: models.NotificationTypeNewBid,
			want:      false,
		},
		{
			name:      "smart message uses bid status toggle",
			prefs:     &models.NotificationPreferences{BidStatusUpdates: false},
			notifType: models.NotificationTypeSmartMessage,
			want:      false,
		},
		{
			name:      "milestone uses video updates toggle",
			prefs:     &models.NotificationPreferences{VideoUpdates: false},
			notifType: models.NotificationTypeMilestone,
			want:      false,
		},
		{
			name:      "marketing uses marketing toggle",
			prefs:     &models.NotificationPreferences{Marketing: false},
			notifType: models.NotificationTypeMarketing,
			want:      false,
		},
		{
			name:      "newsletter uses newsletter toggle",
			prefs:     &models.NotificationPreferences{Newsletter: false},
			notifType: models.NotificationTypeNewsletter,
			want:      false,
		},
		{
			name:      "unknown types default to true",
			prefs:     &models.NotificationPreferences{},
			notifType: "some_future_type",
			want:      true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := preferenceEnabledForNotificationType(tc.prefs, tc.notifType); got != tc.want {
				t.Fatalf("preferenceEnabledForNotificationType(%q) = %t, want %t", tc.notifType, got, tc.want)
			}
		})
	}
}
