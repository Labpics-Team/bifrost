package elevenlabs

import "github.com/maximhq/bifrost/core/schemas"

// RequestAffinity describes stored samples and dictionaries before the native
// speech converter reduces the body to its text, voice and billing parameters.
func (r *ElevenlabsSpeechRequest) RequestAffinity() schemas.RequestAffinity {
	if r == nil || len(r.ExtraParams) > 0 || len(r.PreviousRequestIDs) > 0 ||
		len(r.NextRequestIDs) > 0 || len(r.PronunciationDictionaryLocators) > 0 {
		return schemas.RequestAffinityRequired
	}
	return schemas.RequestAffinityPortable
}
