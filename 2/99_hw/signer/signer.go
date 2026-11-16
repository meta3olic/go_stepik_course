package main

import (
	"fmt"
	"sort"
	"sync"
	"time"
)

const sequenceLength = 6

type HashResult struct {
	Index int
	Hash  string
}

func main() {
	dataList := []string{"0", "1", "2"}

	chanSingleHashIn := make(chan interface{}, len(dataList))
	chanSingleHashOut := make(chan interface{}, len(dataList))
	chanMultiHashOut := make(chan interface{}, len(dataList))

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
	go func() {
		defer close(chanMultiHashOut)
		MultiHash(chanSingleHashOut, chanMultiHashOut)
	}()

	for result := range chanMultiHashOut {
		fmt.Printf("result: %v\n", result)
	}

	fmt.Println("All goroutines completed")
}

func ExecutePipeline(...job) {}

func SingleHash(in, out chan interface{}) {
	for value := range in {
		crc32Ch := make(chan string)
		md5Ch := make(chan string)

		go func(out chan<- string) {
			crc32 := DataSignerCrc32(value.(string))
			out <- crc32
		}(crc32Ch)

		go func(out chan<- string) {
			md5Value := DataSignerMd5(value.(string))
			md5 := DataSignerCrc32(md5Value)
			out <- md5
		}(md5Ch)

		crc32 := <-crc32Ch
		md5 := <-md5Ch

		go func() {
			close(crc32Ch)
			close(md5Ch)
		}()

		out <- fmt.Sprintf("%s~%s", crc32, md5)
	}
}

func MultiHash(in, out chan interface{}) {
	var wg sync.WaitGroup

	count := 5

	for value := range in {
		start := time.Now()
		hashCh := make(chan HashResult, count)
		hashSlice := make([]HashResult, 0, count)

		for index := 0; index <= count; index++ {
			wg.Add(1)

			go func(index int) {
				defer wg.Done()
				prepareHashString := fmt.Sprintf("%d%s", index, value.(string))
				resultHash := DataSignerCrc32(prepareHashString)

				hashCh <- HashResult{
					Index: index,
					Hash:  resultHash,
				}
			}(index)
		}

		go func() {
			wg.Wait()
			close(hashCh)
		}()

		for hashChain := range hashCh {
			hashSlice = append(hashSlice, hashChain)
		}

		result := createHashString(hashSlice)

		out <- result

		elapsed := time.Since(start)
		fmt.Printf("Скрипт отработал за: %s\n", elapsed)
	}
}

func CombineResults(in, out chan interface{}) {}

func createHashString(hashSlice []HashResult) string {
	var result string

	sort.Slice(hashSlice, func(i, j int) bool {
		return hashSlice[i].Index < hashSlice[j].Index
	})

	for _, hashItem := range hashSlice {
		result = fmt.Sprintf("%s%s", result, hashItem.Hash)
	}

	return result
}
