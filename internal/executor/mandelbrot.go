package executor

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"image"
	"image/color"
	"image/png"
	"math"
	"time"
)

const (
	defaultTileSize = 128
	maxTileSize     = 512
	defaultMaxIter  = 500
	maxMaxIter      = 20000
	maxSamples      = 4
)

// mandelbrotTask renders one tile of the Mandelbrot set to a PNG: pure
// floating-point CPU work whose cost varies wildly with the region (points
// inside the set run to max_iter, points far outside escape at once). A
// client splits an image into a grid of tiles and submits one job per tile,
// so the cluster renders it in parallel — and because coloring depends only
// on each pixel's own escape time, tiles rendered on different workers
// stitch together seamlessly.
type mandelbrotTask struct {
	Type    string  `json:"type,omitempty"`
	XMin    float64 `json:"x_min"`
	XMax    float64 `json:"x_max"`
	YMin    float64 `json:"y_min"`
	YMax    float64 `json:"y_max"`
	Width   int     `json:"width"`    // pixels; default 128, max 512
	Height  int     `json:"height"`   // pixels; default 128, max 512
	MaxIter int     `json:"max_iter"` // default 500, max 20000
	// Samples is the anti-aliasing grid: each pixel averages samples×samples
	// sub-pixel points (1 = no anti-aliasing; cost grows with its square).
	Samples int `json:"samples"` // default 1, max 4
}

type mandelbrotResult struct {
	Width     int     `json:"width"`
	Height    int     `json:"height"`
	MaxIter   int     `json:"max_iter"`
	Samples   int     `json:"samples"`
	InSet     int     `json:"in_set_pixels"`
	MeanIter  float64 `json:"mean_iterations"`
	PNG       string  `json:"png"` // data: URI
	ElapsedMS int64   `json:"elapsed_ms"`
}

func parseMandelbrot(raw []byte) (Task, error) {
	var t mandelbrotTask
	if err := decodeStrict(raw, &t); err != nil {
		return nil, err
	}
	if t.XMin == 0 && t.XMax == 0 && t.YMin == 0 && t.YMax == 0 {
		t.XMin, t.XMax, t.YMin, t.YMax = -2.5, 1, -1.25, 1.25 // the whole set
	}
	for _, v := range []float64{t.XMin, t.XMax, t.YMin, t.YMax} {
		if math.IsNaN(v) || math.IsInf(v, 0) || math.Abs(v) > 4 {
			return nil, errors.New("region bounds must be finite and within [-4, 4]")
		}
	}
	if t.XMin >= t.XMax || t.YMin >= t.YMax {
		return nil, errors.New("region must satisfy x_min < x_max and y_min < y_max")
	}
	if t.Width == 0 {
		t.Width = defaultTileSize
	}
	if t.Height == 0 {
		t.Height = defaultTileSize
	}
	if t.Width < 1 || t.Width > maxTileSize || t.Height < 1 || t.Height > maxTileSize {
		return nil, fmt.Errorf("width and height must be between 1 and %d", maxTileSize)
	}
	if t.MaxIter == 0 {
		t.MaxIter = defaultMaxIter
	}
	if t.MaxIter < 10 || t.MaxIter > maxMaxIter {
		return nil, fmt.Errorf("max_iter must be between 10 and %d", maxMaxIter)
	}
	if t.Samples == 0 {
		t.Samples = 1
	}
	if t.Samples < 1 || t.Samples > maxSamples {
		return nil, fmt.Errorf("samples must be between 1 and %d", maxSamples)
	}
	return &t, nil
}

func (*mandelbrotTask) Kind() string { return KindMandelbrot }

func (t *mandelbrotTask) Run(ctx context.Context, rt Runtime) (any, error) {
	start := time.Now()
	img := image.NewNRGBA(image.Rect(0, 0, t.Width, t.Height))
	dx := (t.XMax - t.XMin) / float64(t.Width)
	dy := (t.YMax - t.YMin) / float64(t.Height)

	ss := t.Samples
	sub := float64(ss)
	inSet, totalIter := 0, 0
	for py := 0; py < t.Height; py++ {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		default:
		}
		for px := 0; px < t.Width; px++ {
			var r, g, b float64
			escaped := 0
			for sy := 0; sy < ss; sy++ {
				ci := t.YMax - (float64(py)+(float64(sy)+0.5)/sub)*dy // row 0 is the top edge
				for sx := 0; sx < ss; sx++ {
					cr := t.XMin + (float64(px)+(float64(sx)+0.5)/sub)*dx
					n, smooth := escape(cr, ci, t.MaxIter)
					totalIter += n
					c := interior
					if n < t.MaxIter {
						c = palette(smooth)
						escaped++
					}
					r, g, b = r+float64(c.R), g+float64(c.G), b+float64(c.B)
				}
			}
			if escaped == 0 {
				inSet++
			}
			n := sub * sub
			img.SetNRGBA(px, py, color.NRGBA{
				R: uint8(math.Round(r / n)), G: uint8(math.Round(g / n)), B: uint8(math.Round(b / n)), A: 255,
			})
		}
		rt.Progress(float64(py+1) / float64(t.Height))
	}

	var buf bytes.Buffer
	if err := png.Encode(&buf, img); err != nil {
		return nil, Permanent(fmt.Errorf("encode png: %w", err))
	}
	elapsed := time.Since(start)
	pixels := t.Width * t.Height
	points := pixels * ss * ss
	rt.Logf("rendered %dx%d px at %dx%d samples: %d iterations (%.0f%% of pixels in the set), PNG %d KiB",
		t.Width, t.Height, ss, ss, totalIter, 100*float64(inSet)/float64(pixels), buf.Len()/1024)
	return mandelbrotResult{
		Width:     t.Width,
		Height:    t.Height,
		MaxIter:   t.MaxIter,
		Samples:   ss,
		InSet:     inSet,
		MeanIter:  math.Round(float64(totalIter)/float64(points)*10) / 10,
		PNG:       "data:image/png;base64," + base64.StdEncoding.EncodeToString(buf.Bytes()),
		ElapsedMS: elapsed.Milliseconds(),
	}, nil
}

// interior is the color of points inside the set.
var interior = color.NRGBA{R: 9, G: 10, B: 16, A: 255}

// escape iterates z = z² + c and returns the iteration count plus a smooth
// (fractional) escape value for banding-free coloring.
func escape(cr, ci float64, maxIter int) (int, float64) {
	// Main cardioid and period-2 bulb are inside the set: skip iterating.
	q := (cr-0.25)*(cr-0.25) + ci*ci
	if q*(q+(cr-0.25)) <= 0.25*ci*ci || (cr+1)*(cr+1)+ci*ci <= 0.0625 {
		return maxIter, 0
	}
	var zr, zi, zr2, zi2 float64
	n := 0
	for ; n < maxIter && zr2+zi2 <= 256; n++ {
		zi = 2*zr*zi + ci
		zr = zr2 - zi2 + cr
		zr2, zi2 = zr*zr, zi*zi
	}
	if n >= maxIter {
		return n, 0
	}
	// Normalized iteration count: n + 1 - log2(log|z|).
	return n, float64(n) + 1 - math.Log2(math.Log(zr2+zi2)/2)
}

// palette maps a smooth escape value to a color with a cosine gradient
// (deep blue -> teal -> gold -> white). It depends only on the value, never
// on per-tile normalization, which is what lets tiles stitch.
func palette(v float64) color.NRGBA {
	t := math.Log1p(v) * 0.32
	c := func(phase float64) uint8 {
		x := 0.5 + 0.5*math.Cos(2*math.Pi*(t+phase))
		return uint8(math.Round(255 * x))
	}
	return color.NRGBA{R: c(0.0), G: c(0.15), B: c(0.30), A: 255}
}
