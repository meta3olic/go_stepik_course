package main

import (
	"fmt"
	"sync/atomic"
	"time"
)

const sequenceLength = 6

var totalStepsMultiHash int32

func main() {
	dataList := []string{"0"}

	chanSingleHashIn := make(chan interface{}, len(dataList))
	chanSingleHashOut := make(chan interface{}, len(dataList))

	//chanMultiHashIn := make(chan interface{}, len(dataList))
	//chanMultiHashOut := make(chan interface{}, len(dataList))

	// Первый этап, кладём значения в канал chanSingleHashIn
	go func() {
		defer close(chanSingleHashIn)
		for _, data := range dataList {
			chanSingleHashIn <- data
		}
	}()

	// Второй этап, кладём и получаем данные из канала SingleHash
	go func() {
		defer close(chanSingleHashOut)
		SingleHash(chanSingleHashIn, chanSingleHashOut)
	}()

	// Третий этап, кладём и получаем данные из канала MultiHash
	/*
		go func() {
			defer close(chanMultiHashOut)
			MultiHash(chanSingleHashOut, chanMultiHashOut)
		}()
	*/

	for result := range chanSingleHashOut {
		fmt.Printf("result: %v\n", result)
	}

	go func() {
		close(chanSingleHashOut)
	}()

	fmt.Println("All goroutines completed")
}

func ExecutePipeline(...job) {}

func SingleHash(in, out chan interface{}) {
	for value := range in {
		start := time.Now()

		crc32 := DataSignerCrc32(value.(string))
		md5Value := DataSignerMd5(value.(string))
		md5 := DataSignerCrc32(md5Value)

		out <- fmt.Sprintf("%s~%s", crc32, md5)

		elapsed := time.Since(start)
		fmt.Printf("Скрипт отработал за: %s\n", elapsed)
	}
}

func MultiHash(in, out chan interface{}) {
	for value := range in {
		//fmt.Printf("value:: %v\n", value.(string))

		for index := 0; index <= 5; index++ {
			prepareString := fmt.Sprintf("%d%s", index, value.(string))

			result := DataSignerCrc32(prepareString)
			fmt.Printf("index:: %v\nvalue:: %v\nprepareString:: %v\nresult:: %v\n############################################\n", index, value, prepareString, result)
		}

		out <- value
	}
}

func CombineResults(in, out chan interface{}) {}

// Замеры времени сколько работал скрипт
//func trackTime(start time.Time, name string) {
//	elapsed := time.Since(start)
//	fmt.Printf("%s выполнился за %s\n", name, elapsed)
//}

func increment() {
	atomic.AddInt32(&totalStepsMultiHash, 1)
}

func createDataSignerCrc32(in, out chan string) {

}
