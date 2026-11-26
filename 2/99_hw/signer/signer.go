package main

import (
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

const sequenceLength = 6

type HashResult struct {
	Index int
	Hash  string
}

func main() {
	start := time.Now()

	dataList := []int{0, 1, 1, 2, 3, 5, 8}

	hashSignJobs := []job{
		job(func(in, out chan interface{}) {
			for _, num := range dataList {
				out <- num
			}
		}),
		job(func(in, out chan interface{}) {
			SingleHash(in, out)
		}),
		job(func(in, out chan interface{}) {
			MultiHash(in, out)
		}),
		job(func(in, out chan interface{}) {
			CombineResults(in, out)
		}),
	}

	ExecutePipeline(hashSignJobs...)

	fmt.Println("All goroutines completed")

	elapsed := time.Since(start)
	fmt.Printf("Скрипт отработал за: %s\n", elapsed)
}

func ExecutePipeline(jobs ...job) {
	inChan := make(chan interface{})
	close(inChan)

	for _, work := range jobs {
		outChan := make(chan interface{})

		go func(work job, in, out chan interface{}) {
			defer close(out)
			work(in, out)
		}(work, inChan, outChan)

		inChan = outChan
	}

	for result := range inChan {
		fmt.Printf("result: %v\n", result)
	}
}

func SingleHash(in, out chan interface{}) {
	var mu sync.Mutex
	var wg sync.WaitGroup

	for value := range in {
		data := fmt.Sprint(value)
		wg.Add(1)

		go func(data string) {
			defer wg.Done()
			crc32Ch := make(chan string, 1)

			go func() {
				crc32Ch <- DataSignerCrc32(data)
			}()

			mu.Lock()
			md5OfData := DataSignerMd5(data)
			mu.Unlock()

			crc32OfData := <-crc32Ch
			crc32OfMD5 := DataSignerCrc32(md5OfData)

			out <- crc32OfData + "~" + crc32OfMD5

		}(data)
	}
	wg.Wait()
}

func MultiHash(in, out chan interface{}) {
	var wg sync.WaitGroup

	for value := range in {
		data := fmt.Sprint(value)
		wg.Add(1)

		go func(data string) {
			defer wg.Done()

			var hashWG sync.WaitGroup

			var hashes [6]string

			for index := range hashes {
				hashWG.Add(1)

				go func(index int) {
					defer hashWG.Done()

					hashString := strconv.Itoa(index) + data
					hashes[index] = DataSignerCrc32(hashString)
				}(index)
			}
			hashWG.Wait()

			out <- strings.Join(hashes[:], "")
		}(data)
	}
	wg.Wait()
}

func CombineResults(in, out chan interface{}) {
	var hashes []string

	for value := range in {
		hashes = append(hashes, value.(string))
	}

	sort.Strings(hashes)

	result := strings.Join(hashes, "_")
	out <- result
}
