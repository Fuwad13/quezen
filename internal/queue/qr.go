package queue

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"image"
	"image/color"
	"image/png"
	"net/http"
	"strconv"

	"github.com/Fuwad13/quezen/internal/access"
	repo "github.com/Fuwad13/quezen/internal/db/postgresql/sqlc"
	"github.com/Fuwad13/quezen/internal/httpx"
	"github.com/Fuwad13/quezen/internal/queuecmd"
	"github.com/boombuler/barcode/qr"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

const (
	qrQuietZone = 4
	qrPNGSize   = 512
)

type qrImage struct {
	body        []byte
	contentType string
	fileName    string
}

// @Summary		Download the queue's QR code
// @Description	The QR code of the queue's `join_url` as an image file to print or share. `format` is `png` (default, about 512 px square) or `svg`; anything else answers 422 `validation_failed` with the pointer `/format`. The body is the image itself, sent as an attachment named `quezen-<slug>.png` or `quezen-<slug>.svg` (see `Content-Disposition`). Errors are `application/problem+json`.
// @Description	A queue that does not exist, is deleted, or that the caller is not a member of answers 404 `not_found`. Every role can view a queue, so this route never answers 403. Needs `queue.view` (every member). The response depends on the caller, so it is never cached (`Cache-Control: no-store`).
// @Description	Authenticates with the `__Host-qa_at` cookie or a Bearer access token. It only reads, so it needs no `Idempotency-Key`.
// @Tags			queues
// @Produce		image/png,image/svg+xml,application/problem+json
// @Security		BearerAuth
// @Param			queueId	path		int		true	"Queue id"		minimum(1)
// @Param			format	query		string	false	"Image format"	Enums(png, svg)	default(png)
// @Success		200		{file}		file
// @Header			200		{string}	Content-Disposition	"attachment; filename=quezen-<slug>.png or .svg"
// @Header			200		{string}	Cache-Control		"no-store"
// @Failure		401		{object}	httpx.Problem		"unauthenticated, token_expired, account_disabled"
// @Failure		404		{object}	httpx.Problem		"not_found"
// @Failure		422		{object}	httpx.Problem		"validation_failed: format is not png or svg"
// @Failure		429		{object}	httpx.Problem		"rate_limited"
// @Header			429		{integer}	Retry-After			"Seconds to wait before retrying"
// @Failure		500		{object}	httpx.Problem		"internal_error"
// @Failure		503		{object}	httpx.Problem		"timeout"
// @Router			/queues/{queueId}/qr [get]
func (h *Handler) qr(w http.ResponseWriter, r *http.Request) {
	queueID, ok := h.queueID(w, r)
	if !ok {
		return
	}
	img, err := h.svc.QR(r.Context(), userID(r), queueID, r.URL.Query())
	if err != nil {
		h.writeError(w, r, err)
		return
	}
	w.Header().Set("Content-Type", img.contentType)
	w.Header().Set("Content-Disposition", fmt.Sprintf("attachment; filename=%q", img.fileName))
	w.Header().Set("Content-Length", strconv.Itoa(len(img.body)))
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(img.body)
}

func (s *Service) QR(ctx context.Context, userID uuid.UUID, queueID int64, query map[string][]string) (qrImage, error) {
	q := s.store.Queries()
	row, err := q.GetQueueWithPermission(ctx, repo.GetQueueWithPermissionParams{
		UserID:     userID,
		Permission: access.QueueView,
		QueueID:    queueID,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return qrImage{}, queuecmd.Refusal(ctx, q, queueID, userID, access.QueueView)
	}
	if err != nil {
		return qrImage{}, fmt.Errorf("get queue: %w", err)
	}
	format := "png"
	if v, ok := query["format"]; ok {
		format = ""
		if len(v) > 0 {
			format = v[0]
		}
	}
	if format != "png" && format != "svg" {
		return qrImage{}, queuecmd.ValidationFailed(httpx.FieldError{Pointer: "/format", Code: "invalid_format", Message: "must be png or svg"})
	}
	code, err := qr.Encode(joinURL(s.appURL, row.Slug), qr.M, qr.Auto)
	if err != nil {
		return qrImage{}, fmt.Errorf("encode qr: %w", err)
	}
	modules := code.Bounds().Dx()
	dark := func(x, y int) bool {
		if x < 0 || y < 0 || x >= modules || y >= modules {
			return false
		}
		r, _, _, _ := code.At(x, y).RGBA()
		return r == 0
	}
	name := "quezen-" + row.Slug + "." + format
	if format == "svg" {
		return qrImage{body: renderSVG(modules, dark), contentType: "image/svg+xml", fileName: name}, nil
	}
	body, err := renderPNG(modules, dark)
	if err != nil {
		return qrImage{}, fmt.Errorf("encode png: %w", err)
	}
	return qrImage{body: body, contentType: "image/png", fileName: name}, nil
}

func renderSVG(modules int, dark func(x, y int) bool) []byte {
	side := modules + 2*qrQuietZone
	var b bytes.Buffer
	fmt.Fprintf(&b, `<?xml version="1.0" encoding="UTF-8"?>`+"\n"+`<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 %d %d" width="%d" height="%d" shape-rendering="crispEdges"><rect width="%d" height="%d" fill="#fff"/><path fill="#000" d="`, side, side, qrPNGSize, qrPNGSize, side, side)
	for y := 0; y < modules; y++ {
		for x := 0; x < modules; x++ {
			if dark(x, y) {
				fmt.Fprintf(&b, "M%d %dh1v1h-1z", x+qrQuietZone, y+qrQuietZone)
			}
		}
	}
	b.WriteString(`"/></svg>`)
	return b.Bytes()
}

func renderPNG(modules int, dark func(x, y int) bool) ([]byte, error) {
	side := modules + 2*qrQuietZone
	scale := (qrPNGSize + side - 1) / side
	img := image.NewGray(image.Rect(0, 0, side*scale, side*scale))
	for i := range img.Pix {
		img.Pix[i] = 0xff
	}
	for y := 0; y < modules; y++ {
		for x := 0; x < modules; x++ {
			if !dark(x, y) {
				continue
			}
			for dy := 0; dy < scale; dy++ {
				for dx := 0; dx < scale; dx++ {
					img.SetGray((x+qrQuietZone)*scale+dx, (y+qrQuietZone)*scale+dy, color.Gray{})
				}
			}
		}
	}
	var b bytes.Buffer
	if err := png.Encode(&b, img); err != nil {
		return nil, err
	}
	return b.Bytes(), nil
}
