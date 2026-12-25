package queue

import (
	"bytes"
	"encoding/xml"
	"fmt"
	"image"
	"image/png"
	"net/http"
	"regexp"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/makiuchi-d/gozxing"
	"github.com/makiuchi-d/gozxing/qrcode"
)

func decodeQR(t *testing.T, img image.Image) string {
	t.Helper()
	bmp, err := gozxing.NewBinaryBitmapFromImage(img)
	if err != nil {
		t.Fatal(err)
	}
	hints := map[gozxing.DecodeHintType]any{gozxing.DecodeHintType_PURE_BARCODE: true}
	res, err := qrcode.NewQRCodeReader().Decode(bmp, hints)
	if err != nil {
		t.Fatalf("decode qr: %v", err)
	}
	return res.GetText()
}

func TestQRCode(t *testing.T) {
	e := newEnv(t)
	host := e.user("Host")
	manager := e.user("Manager")
	staff := e.user("Staff")
	stranger := e.user("Stranger")
	q := e.createQueue(host, map[string]any{"name": "Q"})
	e.addMember(q.ID, manager, "manager")
	e.addMember(q.ID, staff, "staff")
	path := fmt.Sprintf("/queues/%d/qr", q.ID)
	wantName := fmt.Sprintf("attachment; filename=%q", "quezen-"+q.Slug+".png")

	for i, query := range []string{"", "?format=png"} {
		res := e.do(call{method: http.MethodGet, path: path + query, user: []uuid.UUID{host, staff}[i]})
		if res.status != http.StatusOK {
			t.Fatalf("status %d body %s", res.status, res.body)
		}
		h := res.header
		if h.Get("Content-Type") != "image/png" || h.Get("Content-Disposition") != wantName || h.Get("Cache-Control") != "no-store" || h.Get("X-Content-Type-Options") != "nosniff" {
			t.Errorf("headers %v", h)
		}
		img, err := png.Decode(bytes.NewReader(res.body))
		if err != nil {
			t.Fatal(err)
		}
		if b := img.Bounds(); b.Dx() != b.Dy() || b.Dx() < 400 {
			t.Errorf("bounds %v", b)
		}
		if got := decodeQR(t, img); got != q.JoinURL {
			t.Errorf("qr text %q, want %q", got, q.JoinURL)
		}
	}

	res := e.do(call{method: http.MethodGet, path: path + "?format=svg", user: manager})
	if res.status != http.StatusOK {
		t.Fatalf("svg status %d body %s", res.status, res.body)
	}
	if res.header.Get("Content-Type") != "image/svg+xml" || res.header.Get("Content-Disposition") != fmt.Sprintf("attachment; filename=%q", "quezen-"+q.Slug+".svg") || res.header.Get("Cache-Control") != "no-store" {
		t.Errorf("svg headers %v", res.header)
	}
	if err := xml.NewDecoder(bytes.NewReader(res.body)).Decode(new(struct{ XMLName xml.Name })); err != nil {
		t.Errorf("svg is not well-formed: %v", err)
	}
	if !strings.Contains(string(res.body), "<svg") {
		t.Errorf("svg body %s", res.body[:60])
	}
	pngRes := e.do(call{method: http.MethodGet, path: path, user: host})
	pngImg, _ := png.Decode(bytes.NewReader(pngRes.body))
	side := pngImg.Bounds().Dx()
	vb := regexp.MustCompile(`viewBox="0 0 (\d+) \d+"`).FindStringSubmatch(string(res.body))
	if vb == nil {
		t.Fatal("no viewBox")
	}
	var units int
	fmt.Sscan(vb[1], &units)
	if side%units != 0 {
		t.Errorf("png side %d is not a multiple of svg side %d", side, units)
	}
	scale := side / units
	dark := regexp.MustCompile(`M(\d+) (\d+)h1v1h-1z`).FindAllStringSubmatch(string(res.body), -1)
	want := map[[2]int]bool{}
	for _, m := range dark {
		var x, y int
		fmt.Sscan(m[1], &x)
		fmt.Sscan(m[2], &y)
		want[[2]int{x, y}] = true
	}
	for y := 0; y < units; y++ {
		for x := 0; x < units; x++ {
			r, _, _, _ := pngImg.At(x*scale+scale/2, y*scale+scale/2).RGBA()
			if (r == 0) != want[[2]int{x, y}] {
				t.Fatalf("svg and png differ at %d,%d", x, y)
			}
		}
	}

	for _, query := range []string{"?format=gif", "?format=PNG", "?format="} {
		res := e.do(call{method: http.MethodGet, path: path + query, user: host})
		p := res.problem(t)
		if res.status != http.StatusUnprocessableEntity || p.Code != "validation_failed" || len(p.Errors) != 1 || p.Errors[0].Pointer != "/format" {
			t.Errorf("%s: status %d body %s", query, res.status, res.body)
		}
	}

	res = e.do(call{method: http.MethodGet, path: path, header: map[string]string{"X-Test-User": "none"}})
	if res.status != http.StatusUnauthorized || res.problem(t).Code != "unauthenticated" {
		t.Errorf("anonymous: status %d body %s", res.status, res.body)
	}

	for name, c := range map[string]call{
		"stranger":          {method: http.MethodGet, path: path, user: stranger},
		"stranger bad type": {method: http.MethodGet, path: path + "?format=gif", user: stranger},
		"missing":           {method: http.MethodGet, path: "/queues/999999/qr", user: host},
		"not an id":         {method: http.MethodGet, path: "/queues/abc/qr", user: host},
	} {
		res := e.do(c)
		if res.status != http.StatusNotFound || res.problem(t).Code != "not_found" {
			t.Errorf("%s: status %d body %s", name, res.status, res.body)
		}
	}

	if del := e.do(call{method: http.MethodDelete, path: fmt.Sprintf("/queues/%d", q.ID), user: host, key: key()}); del.status >= 300 {
		t.Fatalf("delete: %d %s", del.status, del.body)
	}
	res = e.do(call{method: http.MethodGet, path: path, user: host})
	if res.status != http.StatusNotFound || res.problem(t).Code != "not_found" {
		t.Errorf("deleted: status %d body %s", res.status, res.body)
	}
}
