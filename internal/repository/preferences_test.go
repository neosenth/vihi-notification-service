package repository

import (
	"testing"

	"git.xsenth.com/neosenth/vihi-notification-service/internal/models"
)

func TestPreferenceEnabledForNotificationType(t *testing.T) {
	base := &models.NotificationPreferences{
		Likes:                true,
		Comments:             true,
		Follows:              true,
		Mentions:             true,
		Replies:              true,
		Messages:             true,
		VideoUpdates:         true,
		Marketing:            true,
		PauseAll:             false,
		NewGigPostings:       true,
		NewPostNotifications: true,
		QuoteStatusUpdates:   true,
		Newsletter:           true,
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
			name:      "new gig postings uses dedicated toggle",
			prefs:     base,
			notifType: models.NotificationTypeNewGigPosting,
			want:      true,
		},
		{
			name:      "new post uses dedicated toggle",
			prefs:     &models.NotificationPreferences{NewPostNotifications: false},
			notifType: models.NotificationTypeNewPost,
			want:      false,
		},
		{
			name:      "new quote uses quote status toggle",
			prefs:     &models.NotificationPreferences{QuoteStatusUpdates: false},
			notifType: models.NotificationTypeNewQuote,
			want:      false,
		},
		{
			name:      "smart message uses quote status toggle",
			prefs:     &models.NotificationPreferences{QuoteStatusUpdates: false},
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
