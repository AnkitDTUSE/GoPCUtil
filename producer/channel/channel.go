package channel

import "github.com/AnkitDTUSE/GoPCUtil/model"

var Buffer = make(chan model.Job, 50)
