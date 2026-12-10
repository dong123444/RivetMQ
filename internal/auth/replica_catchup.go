package auth

import (
	"crypto/ed25519"
	"crypto/sha256"
	"errors"
	"github.com/dong123444/RivetMQ/internal/meta"
)

func (s *SessionSigner) SignReplicaCatchUpRequest(q meta.ReplicaCatchUpRequest) (meta.ReplicaCatchUpRequest, error) {
	if s == nil || len(s.private) != ed25519.PrivateKeySize || q.Source.PublicKey != s.public {
		return meta.ReplicaCatchUpRequest{}, errors.New("追平读取方与当前密钥不符")
	}
	b, err := meta.ReplicaCatchUpRequestSigningBytes(q)
	if err != nil {
		return meta.ReplicaCatchUpRequest{}, err
	}
	q.Signature = ed25519.Sign(s.private, b)
	return q, nil
}

func (s *SessionSigner) SignReplicaCatchUpReport(q meta.ReplicaCatchUpRequest, r meta.ReplicaCatchUpReport) (meta.ReplicaCatchUpReport, error) {
	if s == nil || len(s.private) != ed25519.PrivateKeySize || r.Reporter.PublicKey != s.public {
		return meta.ReplicaCatchUpReport{}, errors.New("目标报告方与当前密钥不符")
	}
	b, err := meta.ReplicaCatchUpRequestSigningBytes(q)
	if err != nil {
		return meta.ReplicaCatchUpReport{}, err
	}
	r.RequestDigest = sha256.Sum256(b)
	b, err = meta.ReplicaCatchUpReportSigningBytes(q, r)
	if err != nil {
		return meta.ReplicaCatchUpReport{}, err
	}
	r = r.Clone()
	r.Signature = ed25519.Sign(s.private, b)
	return r, nil
}
