curl -X POST https://9kgzb3s6v7.execute-api.us-east-1.amazonaws.com/dev/products \
	-H "Content-Type: application/json" \
	-d '{
	     "name": "USB Cable",
    	     "price" : 9.99,
	     "quantity": 5,
	     "category": "Accessories"
	}'

