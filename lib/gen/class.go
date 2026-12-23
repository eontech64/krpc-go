package gen

import (
	"fmt"

	"github.com/atburke/krpc-go/lib/utils"
	"github.com/atburke/krpc-go/types"
	"github.com/dave/jennifer/jen"
	"github.com/ztrue/tracerr"
)

// GenerateClass generates a struct for a given class definition.
func GenerateClass(f *jen.File, serviceName string, class *types.Class) error {
	className := class.Name
	classDocs, err := utils.ParseXMLDocumentation(class.Documentation, className+" - ")
	if err != nil {
		return tracerr.Wrap(err)
	}

	// Define the struct.
	// A derived class embeds its base, so the base's members are promoted.
	base := jen.Qual(servicePkg, "BaseClass")
	if class.Base != nil {
		base = GetGoType(class.Base, WithPackage(getServicePackage(serviceName)), NoPointerForClass)
	}
	f.Comment(WrapDocComment(classDocs))
	f.Type().Id(className).Struct(base)

	// Define the constructor.
	constructorName := "New" + className
	f.Comment(fmt.Sprintf("%v creates a new %v.", constructorName, className))
	f.Func().Id(constructorName).Params(
		jen.Id("id").Uint64(),
		jen.Id("client").Op("*").Qual(krpcPkg, "KRPCClient"),
	).Op("*").Id(className).Block(
		jen.Id("c").Op(":=").Op("&").Id(className).Values(),
		jen.Id("c").Dot("Client").Op("=").Id("client"),
		jen.Id("c").Dot("SetID").Call(jen.Id("id")),
		jen.Return(jen.Id("c")),
	)
	return nil
}
