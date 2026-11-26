package clock

import "time"

type Clock struct {
	location *time.Location
}

func NewClock() Clock {
	return Clock{location: time.UTC}
}

func (c Clock) Now() time.Time {
	return time.Now().In(c.location)
}

func (c Clock) After(duration time.Duration) <-chan time.Time {
	return time.After(duration)
}

func (c Clock) NewTicker(duration time.Duration) (<-chan time.Time, func()) {
	ticker := time.NewTicker(duration)
	return ticker.C, ticker.Stop
}
