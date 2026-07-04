package model

type Data struct {
	Name string  `gorm:"column:name"`
	Roll int     `gorm:"primaryKey;column:roll"`
	Mark float32 `gorm:"column:marks"`
}

type Job struct {
	Table string
	Row   Data
}
