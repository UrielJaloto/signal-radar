package web

import (
	"html/template"
	"strconv"
	"strings"

	"github.com/UrielJaloto/signal-radar/internal/services/insight"
)

const (
	chartPadding     = 24
	chartLabelLayout = "15:04"
)

var chartTemplate = template.Must(template.ParseFS(embedded, "templates/chart.html"))

type chartView struct {
	Width      int
	Height     int
	Left       int
	Right      int
	Top        int
	Bottom     int
	Peak       int64
	Points     string
	Counts     string
	TimeLabels [2]string
}

func BuildTrendChart(points []insight.PointOutput, width, height int) template.HTML {
	view := chartView{Width: width, Height: height, Left: chartPadding, Right: width - chartPadding, Top: chartPadding, Bottom: height - chartPadding}
	if len(points) > 0 {
		view.Peak = findPeak(points)
		view.Points, view.Counts = plotPoints(points, view)
		view.TimeLabels = [2]string{points[0].Start.UTC().Format(chartLabelLayout), points[len(points)-1].Start.UTC().Format(chartLabelLayout)}
	}
	var builder strings.Builder
	_ = chartTemplate.Execute(&builder, view)
	return template.HTML(builder.String())
}

func findPeak(points []insight.PointOutput) int64 {
	var peak int64
	for _, point := range points {
		peak = max(peak, point.Count)
	}
	return peak
}

func plotPoints(points []insight.PointOutput, view chartView) (string, string) {
	scale := float64(max(view.Peak, 1))
	step := 0.0
	if len(points) > 1 {
		step = float64(view.Right-view.Left) / float64(len(points)-1)
	}
	coordinates, counts := make([]string, len(points)), make([]string, len(points))
	for index, point := range points {
		horizontal := float64(view.Left) + step*float64(index)
		vertical := float64(view.Bottom) - float64(point.Count)/scale*float64(view.Bottom-view.Top)
		coordinates[index] = strconv.FormatFloat(horizontal, 'f', 1, 64) + "," + strconv.FormatFloat(vertical, 'f', 1, 64)
		counts[index] = strconv.FormatInt(point.Count, 10)
	}
	return strings.Join(coordinates, " "), strings.Join(counts, ",")
}
