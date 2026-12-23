package agentcmd

import (
	"bytes"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/spf13/cobra"

	"github.com/daropotter/chmura/internal/api"
	"github.com/daropotter/chmura/internal/apiclient"
	"github.com/daropotter/chmura/internal/identity"
)

const (
	joinKeyName    = "join-key.json"
	enrollmentName = "enrollment.json"
	maxJoinFile    = 1 << 20
)

type joinKey struct {
	Endpoint    string            `json:"endpoint"`
	TokenDigest [sha256.Size]byte `json:"token-digest"`
	RequestKey  string            `json:"request-key"`
	Seed        []byte            `json:"seed"`
}

func newJoinCmd() *cobra.Command {
	var endpoint, tokenPath, caPath, directory string
	cmd := &cobra.Command{
		Use: "join", Short: "Enroll this node and save its client identity",
		Args: func(cmd *cobra.Command, args []string) error {
			if err := cobra.NoArgs(cmd, args); err != nil {
				return &usageError{err}
			}
			return nil
		},
		RunE: func(cmd *cobra.Command, _ []string) error {
			if err := cmd.Context().Err(); err != nil {
				return err
			}
			if endpoint == "" || tokenPath == "" || directory == "" {
				return &usageError{errors.New("join requires --url, --token-file and --identity-dir")}
			}
			transport, err := apiclient.HTTPClientWithCA(caPath)
			if err != nil {
				return &usageError{err}
			}
			if transport != nil {
				defer transport.CloseIdleConnections()
			}
			client, err := apiclient.New(endpoint, transport)
			if err != nil {
				return &usageError{err}
			}
			token, digest, err := loadJoinToken(tokenPath)
			if err != nil {
				return &usageError{err}
			}
			dir, err := openIdentityDirectory(directory)
			if err != nil {
				return err
			}
			defer dir.Close()
			attempt, err := loadOrCreateJoinKey(dir, endpoint, digest)
			if err != nil {
				return err
			}
			key := ed25519.NewKeyFromSeed(attempt.Seed)
			csr, err := x509.CreateCertificateRequest(rand.Reader, &x509.CertificateRequest{}, key)
			if err != nil {
				return fmt.Errorf("create node certificate request: %w", err)
			}
			receipt, err := client.JoinNodeWithCertificate(cmd.Context(), token, attempt.RequestKey, csr)
			if err != nil {
				return err
			}
			if err := validateJoinCertificate(receipt, key.Public().(ed25519.PublicKey)); err != nil {
				return err
			}
			if err := saveEnrollment(dir, receipt); err != nil {
				return err
			}
			_, err = fmt.Fprintln(cmd.OutOrStdout(), receipt.ID)
			return err
		},
	}
	cmd.Flags().StringVar(&endpoint, "url", "", "Installation HTTPS endpoint")
	cmd.Flags().StringVar(&tokenPath, "token-file", "", "Private file containing the node join token")
	cmd.Flags().StringVar(&caPath, "ca-cert", "", "PEM CA certificates to trust in addition to system roots")
	cmd.Flags().StringVar(&directory, "identity-dir", "", "Private directory for this node's key and enrollment receipt")
	return cmd
}

func loadJoinToken(path string) (string, [sha256.Size]byte, error) {
	dir, err := os.OpenRoot(filepath.Dir(path))
	if err != nil {
		return "", [sha256.Size]byte{}, fmt.Errorf("open node join token directory: %w", err)
	}
	defer dir.Close()
	data, err := readPrivateFile(dir, filepath.Base(path), identity.NodeJoinTokenLength+2)
	if err != nil {
		return "", [sha256.Size]byte{}, fmt.Errorf("read node join token: %w", err)
	}
	if token, hasNewline := bytes.CutSuffix(data, []byte("\n")); hasNewline {
		data = bytes.TrimSuffix(token, []byte("\r"))
	}
	token := string(data)
	digest, ok := identity.NodeJoinTokenDigest(token)
	if !ok {
		return "", [sha256.Size]byte{}, errors.New("invalid node join token file")
	}
	return token, digest, nil
}

func loadOrCreateJoinKey(dir *os.Root, endpoint string, digest [sha256.Size]byte) (joinKey, error) {
	_, receiptErr := dir.Lstat(enrollmentName)
	if receiptErr != nil && !errors.Is(receiptErr, os.ErrNotExist) {
		return joinKey{}, fmt.Errorf("check enrollment receipt: %w", receiptErr)
	}
	data, err := readPrivateFile(dir, joinKeyName, maxJoinFile)
	if errors.Is(err, os.ErrNotExist) {
		if receiptErr == nil {
			return joinKey{}, errors.New("enrollment receipt exists without its join key")
		}
		seed := make([]byte, ed25519.SeedSize)
		rand.Read(seed)
		attempt := joinKey{Endpoint: endpoint, TokenDigest: digest, RequestKey: rand.Text(), Seed: seed}
		if err := publishJoinFile(dir, joinKeyName, attempt); err != nil && !errors.Is(err, os.ErrExist) {
			return joinKey{}, fmt.Errorf("save node join key: %w", err)
		}
		data, err = readPrivateFile(dir, joinKeyName, maxJoinFile)
	}
	if err != nil {
		return joinKey{}, fmt.Errorf("read node join key: %w", err)
	}
	var attempt joinKey
	if err := json.Unmarshal(data, &attempt); err != nil || len(attempt.Seed) != ed25519.SeedSize || attempt.RequestKey == "" {
		return joinKey{}, errors.New("invalid node join key file")
	}
	if attempt.Endpoint != endpoint || attempt.TokenDigest != digest {
		return joinKey{}, errIdentityConflict
	}
	if err := syncIdentityDirectory(dir); err != nil {
		return joinKey{}, fmt.Errorf("sync node join key: %w", err)
	}
	return attempt, nil
}

func validateJoinCertificate(receipt api.NodeJoined, publicKey ed25519.PublicKey) error {
	leaf, err := x509.ParseCertificate(receipt.CertificateDER)
	if err != nil {
		return errors.New("server returned an invalid node client certificate")
	}
	key, ok := leaf.PublicKey.(ed25519.PublicKey)
	now := time.Now()
	if !ok || !key.Equal(publicKey) || leaf.IsCA || now.Before(leaf.NotBefore) || !now.Before(leaf.NotAfter) ||
		leaf.KeyUsage&x509.KeyUsageDigitalSignature == 0 ||
		len(leaf.URIs) != 1 || leaf.URIs[0].String() != identity.NodeIdentityURI(receipt.ID).String() ||
		len(leaf.ExtKeyUsage) != 1 || leaf.ExtKeyUsage[0] != x509.ExtKeyUsageClientAuth {
		return errors.New("server certificate does not match the enrolled node and key")
	}
	return nil
}

func saveEnrollment(dir *os.Root, receipt api.NodeJoined) error {
	if err := publishJoinFile(dir, enrollmentName, receipt); err != nil {
		if !errors.Is(err, os.ErrExist) {
			return fmt.Errorf("save node enrollment: %w", err)
		}
		data, err := readPrivateFile(dir, enrollmentName, maxJoinFile)
		if err != nil {
			return fmt.Errorf("read node enrollment: %w", err)
		}
		var prior api.NodeJoined
		if err := json.Unmarshal(data, &prior); err != nil {
			return errors.New("invalid saved node enrollment")
		}
		if prior.ID != receipt.ID || prior.ClusterID != receipt.ClusterID || prior.Location != receipt.Location ||
			prior.DeclarationID != receipt.DeclarationID || !bytes.Equal(prior.CertificateDER, receipt.CertificateDER) {
			return errIdentityConflict
		}
	}
	return syncIdentityDirectory(dir)
}
