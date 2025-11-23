str=input("Enter a string :")

if str==str[::-1]:
    print(f"{str} is a palindrome")
else:
    print("not a palindrome")



    ##number is palindrome or not

num=int(input("Enter a number :"))
temp=num
rev=0

while num>0:
    digit=num%10
    rev=rev*10+digit
    num //=10
if temp==rev:
    print("number is palindrome")
else:
    print("number is not a palindrome")